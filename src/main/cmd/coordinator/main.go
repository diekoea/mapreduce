package main

import (
	"flag"
	"mapreduce"
	"mapreduce/common/constants"
	"mapreduce/common/models"
	"time"
)

func main() {
	inputBaseDir := flag.String("dir", "", "Input directory")
	filePattern := flag.String("match", "*", "Regex to match input files")
	format := flag.String("ext", "txt", "File extension of input")
	nMap := flag.Int("nMachines", 5, "Number of machine(s)")
	nReduce := flag.Int("nPartitions", 5, "Number of output partition(s)")

	flag.Parse()

	mrSpec := models.MapReduceSpec{
		Input: &models.MapReduceInput{
			FileBaseDir: *inputBaseDir,
			FilePattern: *filePattern,
			FileFormat:  *format,
		},
		Output: &models.MapReduceOutput{
			NTasks: *nReduce,
		},
		NMachines: *nMap,
	}

	mapreduce.MapReduce(&mrSpec)

	// wait for all workers to finish before exiting
	time.Sleep(constants.TenSeconds)
}
