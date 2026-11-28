package models

type MapReduceOutput struct {
	FileBase   string
	FileFormat string
	Reducer    func(string, []string) string
	nTasks     int
}
