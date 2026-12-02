# MapReduce

A basic implementation of the MapReduce framework as described in
[MapReduce: Simplified Data Processing on Large Clusters](https://research.google/pubs/mapreduce-simplified-data-processing-on-large-clusters/)
(Dean & Ghemawat, 2004), written in Go.

## What it does

A job runs as one **coordinator** process and M **worker** processes. They communicate only through RPC (Go `net/rpc`
over Unix domain sockets).

1. **Input split.** The coordinator reads every file matching `<input dir>/<glob>.<ext>` in name order and splits the
   lines into M files, one per map task. It creates M map tasks and R reduce tasks.
2. **Map.** Each worker polls the coordinator for a task every second. A map task runs the app's `Map` on its split,
   hashes each key into one of R partitions, and writes R intermediate files (JSON lines) to the worker's own folder.
3. **Reduce.** Reduce tasks are not handed out until every map task is complete. Reduce task r fetches partition r from
   every map task's worker over RPC, groups the values by key, runs the app's `Reduce` once per key, and writes its
   output sorted by key. The coordinator copies each reduce output into its own output folder.
4. **Completion.** The job is complete when every reduce task is complete. Workers exit when the coordinator reports the
   job complete. The coordinator stays up 10 seconds after completion so that polling workers see it, then exits.

### Failure handling

| Event                                                             | Behavior                                                                                                                                                                                                                                               |
| ----------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Worker stops answering heartbeats (checked every second)          | Its map tasks are reset and re-run on another worker, **including completed ones**, because their output lived on that worker. Its intermediate files are removed from reduce tasks that haven't finished. Its in-progress reduce task is reset. |
| Task in progress for more than 10 seconds                         | The task is reassigned to the next worker that asks.                                                                                                                                                                                                   |
| Completion report from a worker the task is no longer assigned to | Rejected. Only the current owner's result is accepted.                                                                                                                                                                                                 |
| Worker reports a task as failed                                   | The task goes back to idle and is reassigned.                                                                                                                                                                                                          |
| Crash during a file write                                         | No partial files. Every file is written to a temporary file, flushed to disk, then renamed into place.                                                                                                                                                 |
| Coordinator stops responding                                      | Each worker exits with an error after 30 failed requests in a row. The job is lost; coordinator state is in memory only.                                                                                                                               |

## How to run

### Prerequisites

- Go 1.21 or later
- bash on macOS or Linux

### Steps

1. Make the script executable (first time only):

   ```bash
   chmod +x src/mapreduce.sh
   ```
2. Run the job:

   ```bash
   cd src
   ./mapreduce.sh
   ```

   The script builds and vets the code, deletes the previous run's output, starts the coordinator and one worker per
   machine in the background, and waits for all of them.
3. Confirm the result. Expected terminal output:

   ```
   == build
   == start coordinator (machines=5 reduces=5 input=…/src/data)
   == start 5 worker(s) (app=wordcount)
   coordinator: done
   worker-<pid>: done        (one line per worker)
   ```

   The script exits with `0`. Any other exit code means a process failed (see [If the run fails](#if-the-run-fails)).
4. Read the output in `src/main/coordinator/out/mapreduce/`. There is one file per reduce task,
   `mapreduce-out-<r>.txt`, with one `<key> <value>` line per key, sorted by key.
   To stop a run, press **Ctrl+C**. The script stops the coordinator and every worker it started, and exits with `130`.

### Flags

| Flag                                                        | Default       | Meaning                                                                                                                      |
| ----------------------------------------------------------- | ------------- | ---------------------------------------------------------------------------------------------------------------------------- |
| `-m`                                                      | `5`         | Number of machines: worker processes started, and map tasks created                                                          |
| `-r`                                                      | `5`         | Number of reduce tasks, which is the number of output files                                                                  |
| `-d`                                                      | `src/data`  | Input folder. A relative path is resolved from the directory you run the script in                                           |
| `-g`                                                      | `*`         | Glob pattern for input file names, **without** the extension. Quote it (`-g "pg-*"`) so your shell doesn't expand it |
| `-e`                                                      | `txt`       | Input file extension, without the dot                                                                                        |
| `-a`                                                      | `wordcount` | Name of the app to run (case-insensitive)                                                                                    |
| An unknown flag prints the usage text and exits with `2`. |               |                                                                                                                              |

### Usage

```bash
./mapreduce.sh                            # 5 machines, 5 reduce tasks, word count over src/data/*.txt
./mapreduce.sh -m 3 -r 4                  # 3 machines, 4 output files
./mapreduce.sh -d ~/books -g "pg-*"       # only ~/books/pg-*.txt
./mapreduce.sh -d ~/logs -e log -a myapp  # ~/logs/*.log through the app "myapp"
```

### Files written

All paths are under `src/main/` and are git-ignored. Each run deletes the previous run's files first.

| Path                                                          | Contents                                             |
| ------------------------------------------------------------- | ---------------------------------------------------- |
| `coordinator/in/mapreduce/map-in-<i>.txt`                   | Input split for map task i                           |
| `workers/worker-<pid>/map/map-<i>/map-out-<r>.txt`          | Partition r of map task i, on the worker that ran it |
| `workers/worker-<pid>/reduce/reduce-<r>/reduce-out-<r>.txt` | Output of reduce task r, on the worker that ran it   |
| `coordinator/out/mapreduce/mapreduce-out-<r>.txt`           | **Final output** of reduce task r              |
| `logs/coordinator.log`, `logs/worker-<pid>.log`           | All output of each process                           |

### If the run fails

| Symptom                                       | Cause                                                                                         | Action                                                                                                                  |
| --------------------------------------------- | --------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------- |
| Script stops after `== build`               | Compile or `go vet` error                                                                   | Fix the errors printed above it                                                                                         |
| `cd: … No such file or directory` at start | The `-d` folder doesn't exist                                                               | Check the path                                                                                                          |
| `coordinator: exited with 2`                | The coordinator panicked: no input file matched, or `-m`/`-r` is 0 or less                | Read `src/main/logs/coordinator.log`. Check `-d`, `-g` and `-e` together: the pattern is `<dir>/<glob>.<ext>` |
| `worker-<pid>: exited with 1`               | The worker couldn't reach the coordinator 30 times in a row, or the app name isn't registered | Read `src/main/logs/worker-<pid>.log` and `coordinator.log`                                                         |
| Script never finishes                         | A task fails repeatedly and keeps being retried                                               | Read the worker logs for the repeated error, then stop with Ctrl+C                                                      |

## Adding an app

1. Create `src/main/registry/apps/<name>/<name>.go` in `package <name>`, with these two functions:
   ```go
   // document: the input split's file name (e.g. "map-in-0"), not the original file name
   // contents: the full text of the split
   func Map(document string, contents string) []models.KeyValue
   // called once per distinct key, with every value emitted for that key
   func Reduce(key string, values []string) string
   ```
2. Register both under the app name, in **lowercase**, in the package's `init()`:
   ```go
   func init() {
       registry.Mappers["<name>"] = Map
       registry.Reducers["<name>"] = Reduce
   }
   ```
3. Add a blank import to `src/main/registry/apps/apps.go`:
   ```go
   _ "mapreduce/registry/apps/<name>"
   ```
4. Run it:
   ```bash
   ./mapreduce.sh -a <name>
   ```

Use `src/main/registry/apps/wordcount/wordcount.go` as a reference. Registering two apps under the same name is not
detected: the one registered last replaces the other.

## Single machine vs. multiple machines

This implementation was run as separate processes on a single machine. Every process shares nothing with the others
except RPC, so the design transfers to multiple machines with two changes:

- **Transport:** replace Unix domain sockets with TCP, and use `host:port` worker and coordinator addresses.
- **Storage:** write intermediate and output files to shared storage, such as Azure Blob Storage or Amazon S3, instead
  of each worker's local disk.
