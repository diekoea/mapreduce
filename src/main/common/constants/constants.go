package constants

import "time"

const CoordinatorAddress = "main/coordinator"

const WorkerAddressPrefix = "main/worker"

const MapTaskIdPrefix = "map"

const ReduceTaskIdPrefix = "reduce"

const MapTaskOutputPartitionFolderPrefix = "partition-"

const CoordinatorOutDir = "out/mapreduce"

const HyphenSeparator = "-"

const ForwardSlashSeparator = "/"

const BackwardSlashSeparator = "\\"

const EmptyString = ""

var PathSeparators []string = []string{ForwardSlashSeparator, BackwardSlashSeparator}

const CaptureAll = "*"

const TextFileExtension = "txt"

const FaultCheckInterval = time.Second

const FiveSeconds = 5 * time.Second

const TenSeconds = 10 * time.Second

const TaskCompletionTimeout = TenSeconds
