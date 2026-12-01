package constants

import "time"

const CoordinatorAddress = "main/coordinator"

const WorkerAddressPrefix = "main/worker"

const MapTaskIdPrefix = "map"

const ReduceTaskIdPrefix = "reduce"

const CoordinatorInDir = "coordinator/in/mapreduce"

const CoordinatorOutDir = "coordinator/out/mapreduce"

const WorkerMapOutDirNamePattern = "workers/%s/map/%s"

const WorkerReduceOutDirNamePattern = "workers/%s/reduce/%s"

const MapTaskInFileNamePrefix = "map-in"

const MapTaskOutputFileNamePrefix = "map-out"

const ReduceTaskOutputFileNamePrefix = "reduce-out"

const MapReduceOutFileNamePrefix = "mapreduce-out"

const HyphenSeparator = "-"

const ForwardSlashSeparator = "/"

const BackwardSlashSeparator = "\\"

const EmptyString = ""

var PathSeparators []string = []string{ForwardSlashSeparator, BackwardSlashSeparator}

const CaptureAll = "*"

const TextFileExtension = "txt"

const WorkerMaxConsecutiveFailures = 30

const FaultCheckInterval = OneSecond

const TaskRequestInterval = OneSecond

const TaskRequestTimeout = FiveSeconds

const HeartBeatTimeout = FiveSeconds

const FileIOTimeout = TenSeconds

const CompleteTaskTimeout = ThirtySeconds

const OneSecond = 1 * time.Second

const FiveSeconds = 5 * time.Second

const TenSeconds = 10 * time.Second

const ThirtySeconds = 30 * time.Second

const TaskCompletionTimeout = TenSeconds
