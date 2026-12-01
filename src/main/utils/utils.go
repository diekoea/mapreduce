package utils

import (
	"encoding/json"
	"fmt"
	"io"
	"mapreduce/common/constants"
	"mapreduce/common/models"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
)

func ToHash(s string, mod ...int) int {
	hash := 0
	for _, c := range s {
		hash = (hash*31 + int(c)) % 1000000007
	}

	if len(mod) > 0 {
		hash = hash % mod[0]
	}

	return hash
}

func Encode(kvs []models.KeyValue) (string, error) {
	var stringBuilder strings.Builder
	encoder := json.NewEncoder(&stringBuilder)
	for _, kv := range kvs {
		if err := encoder.Encode(kv); err != nil {
			return "", err
		}
	}

	return stringBuilder.String(), nil
}

func Decode(fContent string) ([]models.KeyValue, error) {
	stringReader := strings.NewReader(fContent)
	decoder := json.NewDecoder(stringReader)

	kvs := make([]models.KeyValue, 0)

	for {
		var kv models.KeyValue
		err := decoder.Decode(&kv)
		if err == io.EOF {
			return kvs, nil
		}

		if err != nil {
			return nil, err
		}

		kvs = append(kvs, kv)
	}
}

func PartitionContent(content map[string]string, nPartitions int) map[string]string {
	partitions := make(map[string]string, nPartitions)

	fNames := make([]string, 0, len(content))
	for key := range content {
		fNames = append(fNames, key)
	}
	sort.Strings(fNames)

	lines := make([]string, 0)
	for _, fName := range fNames {
		lines = append(lines, strings.Split(content[fName], "\n")...)
	}

	chunkSize := (len(lines) + nPartitions - 1) / nPartitions
	for i := 0; i < nPartitions; i++ {
		start := i * chunkSize
		end := min((i+1)*chunkSize, len(lines))

		chunk := []string{}
		if start < end {
			chunk = lines[start:end]
		}

		partitionFName := fmt.Sprintf("%s-%d", constants.MapTaskInFileNamePrefix, i)
		partitions[partitionFName] = strings.Join(chunk, "\n")
	}

	return partitions
}

func ReadFiles(fileIOParams *models.FileIOParams) (map[string]string, error) {
	result := make(map[string]string)
	errs := make([]error, 0)

	sanitizedBaseDir := strings.ReplaceAll(
		strings.TrimSpace(fileIOParams.FileBaseDir),
		constants.BackwardSlashSeparator,
		constants.ForwardSlashSeparator)

	if len(sanitizedBaseDir) == 0 {
		return result, fmt.Errorf("Invalid Base Dir %s", fileIOParams.FileBaseDir)
	}

	trailingChar := string(sanitizedBaseDir[len(sanitizedBaseDir)-1])
	if slices.Contains(constants.PathSeparators, trailingChar) {
		sanitizedBaseDir = sanitizedBaseDir[:len(sanitizedBaseDir)-1]
	}

	if len(sanitizedBaseDir) == 0 {
		return result, fmt.Errorf("Invalid Base Dir %s", fileIOParams.FileBaseDir)
	}

	sanitizedFilePattern := strings.ReplaceAll(
		strings.TrimSpace(fileIOParams.FilePattern),
		constants.BackwardSlashSeparator,
		constants.ForwardSlashSeparator)

	if len(sanitizedFilePattern) == 0 {
		sanitizedFilePattern = constants.CaptureAll
	}

	sanitizedFileFormat := strings.TrimSpace(fileIOParams.FileFormat)
	if len(sanitizedFileFormat) == 0 {
		sanitizedFileFormat = constants.TextFileExtension
	}

	filePathStr := fmt.Sprintf("%s/%s.%s", sanitizedBaseDir, sanitizedFilePattern, sanitizedFileFormat)
	matches, err := filepath.Glob(filePathStr)
	if err != nil {
		return result, fmt.Errorf("No matches found for pattern %s: %v", filePathStr, err)
	}

	// TODO: stop single failure from blocking the entire read
	for _, match := range matches {
		content, err := doReadFile(match)
		if err != nil {
			errs = append(errs, fmt.Errorf("Failed to read content for file %s: %v", match, err))
			continue
		}
		fName := strings.TrimSuffix(filepath.Base(match), "."+sanitizedFileFormat)
		result[fName] = content
	}

	if len(errs) > 0 {
		return result, fmt.Errorf("Errors occurred while reading files: %v", errs)
	}

	return result, nil
}

func WriteFiles(fileIOParams *models.FileIOParams, content map[string]string) (map[string]bool, error) {
	errs := make([]error, 0)
	status := make(map[string]bool)

	sanitizedBaseDir := strings.ReplaceAll(
		strings.TrimSpace(fileIOParams.FileBaseDir),
		constants.BackwardSlashSeparator,
		constants.ForwardSlashSeparator)

	if len(sanitizedBaseDir) == 0 {
		return status, fmt.Errorf("Invalid Base Dir %s", fileIOParams.FileBaseDir)
	}

	trailingChar := string(sanitizedBaseDir[len(sanitizedBaseDir)-1])
	if slices.Contains(constants.PathSeparators, trailingChar) {
		sanitizedBaseDir = sanitizedBaseDir[:len(sanitizedBaseDir)-1]
	}

	if len(sanitizedBaseDir) == 0 {
		return status, fmt.Errorf("Invalid Base Dir %s", fileIOParams.FileBaseDir)
	}

	sanitizedFilePattern := strings.ReplaceAll(
		strings.TrimSpace(fileIOParams.FilePattern),
		constants.BackwardSlashSeparator,
		constants.ForwardSlashSeparator)

	if len(sanitizedFilePattern) == 0 {
		sanitizedFilePattern = ""
	}

	sanitizedFileFormat := strings.TrimSpace(fileIOParams.FileFormat)
	if len(sanitizedFileFormat) == 0 {
		sanitizedFileFormat = constants.TextFileExtension
	}

	for fName, fContent := range content {
		filePathStr := fmt.Sprintf("%s/%s.%s", sanitizedBaseDir, fName, sanitizedFileFormat)
		err := doWriteFile(filePathStr, fContent)
		if err != nil {
			errs = append(errs, fmt.Errorf("Failed to write content to file %s: %v", fName, err))
			continue
		}
		status[fName] = true
	}

	if len(errs) > 0 {
		return status, fmt.Errorf("Errors occurred while writing files: %v", errs)
	}

	return status, nil
}

func doReadFile(path string) (string, error) {
	handle, err := os.Open(path)
	defer handle.Close()
	if err != nil {
		return "", fmt.Errorf("Error opening file %s: %v", path, err)
	}

	bytes, err := io.ReadAll(handle)
	if err != nil {
		return "", fmt.Errorf("Error reading file %s: %v", path, err)
	}

	return string(bytes), nil
}

// atomic write to disk
func doWriteFile(path string, content string) error {
	if err := os.MkdirAll(filepath.Dir(path), os.ModePerm); err != nil {
		return fmt.Errorf("Error creating directories for path %s: %v", path, err)
	}

	tmpHandle, err := os.CreateTemp(filepath.Dir(path), "tmp-*")
	if err != nil {
		return fmt.Errorf("Error creating temp file for path %s: %v", path, err)
	}

	// Clean up the temp file
	defer tmpHandle.Close()
	defer os.Remove(tmpHandle.Name())

	_, err = tmpHandle.WriteString(content)
	if err != nil {
		return fmt.Errorf("Error writing to temp file %s: %v", tmpHandle.Name(), err)
	}

	err = tmpHandle.Sync()
	if err != nil {
		return fmt.Errorf("Error saving temp file on disk %s: %v", tmpHandle.Name(), err)
	}

	err = tmpHandle.Close()
	if err != nil {
		return fmt.Errorf("Error closing temp file %s: %v", tmpHandle.Name(), err)
	}

	err = os.Rename(tmpHandle.Name(), path)
	if err != nil {
		return fmt.Errorf("Error renaming temp file %s to %s: %v", tmpHandle.Name(), path, err)
	}

	return nil
}

func GetPartition(fName string) (int, error) {
	if !strings.HasPrefix(fName, constants.MapTaskOutputFileNamePrefix+constants.HyphenSeparator) {
		return 0, fmt.Errorf("Invalid file name: %s", fName)
	}

	partitionKeyStr := strings.TrimPrefix(fName, constants.MapTaskOutputFileNamePrefix+constants.HyphenSeparator)
	partitionKey, err := strconv.Atoi(partitionKeyStr)
	if err != nil {
		return 0, fmt.Errorf("Error parsing partition from file name %s: %v", fName, err)
	}

	if partitionKey < 0 {
		return 0, fmt.Errorf("Partition cannot be negative")
	}

	return partitionKey, nil
}
