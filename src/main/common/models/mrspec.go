package models

type MapReduceSpec struct {
	Input     *MapReduceInput
	Output    *MapReduceOutput
	MapMB     int
	ReduceMB  int
	NMachines int
}

func (mrSpec *MapReduceSpec) IsValid() bool {
	if mrSpec == nil {
		return false
	}

	if mrSpec.Input == nil ||
		len(mrSpec.Input.FileBaseDir) == 0 {
		return false
	}

	if mrSpec.Output.NTasks == 0 {
		return false
	}

	return true
}
