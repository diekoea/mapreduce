#!/usr/bin/env bash
# Build, start one coordinator + M workers and waits for the job.
#
# Usage: ./mapreduce.sh [-m map machines] [-r reduce tasks] [-d input dir] [-g glob] [-e file ext] [-a app]
# ./mapreduce.sh 5 machines, 5 reduces, ./data, wordcount
# ./mapreduce.sh -m 6 -r 4 -d ./data -g "pg-*" -e "txt" -a wordcount
set -euo pipefail
WORKING_DIR = "$(cd "$(dirname "$0")" && pwd)"

NMACHINES=5
NREDUCE=5
DIR="$WORKING_DIR/data"
PATTERN=*
IN_EXT="txt"
APP=wordcount

while getopts "m:r:d:g:e:a:" opt; do
    case "$opt" in
    m) NMACHINES=$OPTARG ;;
    r) NREDUCE=$OPTARG ;;
    d) DIR=$OPTARG ;;
    g) PATTERN=$OPTARG ;;
    e) IN_EXT=$OPTARG ;;
    a) APP=$OPTARG ;;
    *) sed -n '4,6p' "$0"; exit 2 ;;
    esac
done

DIR="$(cd "$DIR" && pwd)"
cd "$WORKING_DIR/main"

# Windows (Git Bash) needs .exe on the built binaries
EXT=""
[[ "$(go env GOOS)" == "windows" ]] && EXT=".exe"

echo "== build"
go build ./...
go vet ./...
mkdir -p bin logs
go build -o "bin/coordinator$EXT" ./cmd/coordinator
go build -o "bin/worker$EXT" ./cmd/worker

# start clean: previous run's splits, intermediate files, output and sockets
rm -rf coordinator workers ./*.sock logs/*.log

echo "== start coordinator (machines=$NMACHINES reduces=$NREDUCE input=$DIR)"
"./bin/coordinator$EXT" -dir "$DIR" -match "$PATTERN" -ext "$IN_EXT" -nMachines "$NMACHINES" -nPartitions "$NREDUCE" > logs/coordinator.log 2>&1 &
COORDINATOR_PID=$!
sleep 1 # let it split the input and open its socket

echo "== start $NMACHINES worker(s) (app=$APP)"
WORKER_PIDS=()
for ((i = 1; i <= NMACHINES; i++)); do
    bash -c 'exec "./bin/worker$1" -app "$2" -Id "$$" > "logs/worker-$$.log" 2>&1' _ "$EXT" "$APP" &
    WORKER_PIDS+=($!)
done

# Ctrl+C stops everything this script started
trap 'echo "== stopping"; kill "$COORDINATOR_PID" "${WORKER_PIDS[@]}" 2>/dev/null || true; exit 130' INT TERM

FAILED=0
if wait "$COORDINATOR_PID"; then
    echo "coordinator: done"
else
    echo "coordinator: exited with $? (see logs/coordinator.log)"
FAILED=1
fi

for pid in "${WORKER_PIDS[@]}"; do
    if wait "$pid"; then
        echo "worker-$pid: done"
    else
        echo "worker-$pid: exited with $? (see logs/worker-$pid.log)"
    FAILED=1
    fi
done

exit "$FAILED"