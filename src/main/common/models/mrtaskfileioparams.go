package models

// input for a MapReduce task
type FileIOParams struct {
	ServerAddress string
	FileBaseDir   string
	FilePattern   string
	FileFormat    string
}

func (params *FileIOParams) ToString() string {
	var str string
	str += "ServerAddress: " + params.ServerAddress + "\n"
	str += "FileBaseDir: " + params.FileBaseDir + "\n"
	str += "FilePattern: " + params.FilePattern + "\n"
	str += "FileFormat: " + params.FileFormat + "\n"
	return str
}
