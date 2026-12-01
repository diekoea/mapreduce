package models

type MapReduceSpec struct {
	Input     *MapReduceInput
	Output    *MapReduceOutput
	MapMB     int
	ReduceMB  int
	NMachines int
}

func (mrSpec *MapReduceSpec) IsValid() bool {
	if mrSpec == nil ||
		mrSpec.NMachines <= 0 ||
		mrSpec.Input == nil ||
		len(mrSpec.Input.FileBaseDir) == 0 ||
		mrSpec.Output == nil ||
		mrSpec.Output.NTasks <= 0 {
		return false
	}

	return true
}
