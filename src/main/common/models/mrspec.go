package models

type MapReduceSpec struct {
	Input     *MapReduceInput
	Output    *MapReduceOutput
	MapMB     int
	ReduceMB  int
	NMachines int
}
