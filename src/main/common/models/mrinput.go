package models

type MapReduceInput struct {
	FileBaseDir string
	FilePattern string
	FileFormat  string
	Mapper      func(string, string) []KeyValue
	Combiner    func(string, []string) KeyValue
}
