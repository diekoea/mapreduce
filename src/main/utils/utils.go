package utils

import (
	"fmt"
	"io"
	"mapreduce/common/constants"
	"mapreduce/common/models"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

func ToHash(s string) int {
	hash := 0
	for _, c := range s {
		hash = (hash*31 + int(c)) % 1000000007
	}
	return hash
}

func ReadFiles(fileIOParams *models.FileIOParams) (map[string]string, error) {
	result := make(map[string]string)

	sanitizedBaseDir := strings.ReplaceAll(
		strings.ToLower(strings.TrimSpace(fileIOParams.FileBaseDir)),
		constants.BackwardSlashSeparator,
		constants.ForwardSlashSeparator)

	trailingChar := string(sanitizedBaseDir[len(sanitizedBaseDir)-1])
	if slices.Contains(constants.PathSeparators, trailingChar) {
		sanitizedBaseDir = sanitizedBaseDir[:len(sanitizedBaseDir)-1]
	}

	if len(sanitizedBaseDir) == 0 {
		return result, fmt.Errorf("Invalid Base Dir %s", fileIOParams.FileBaseDir)
	}

	sanitizedFilePattern := strings.ReplaceAll(
		strings.ToLower(strings.TrimSpace(fileIOParams.FilePattern)),
		constants.BackwardSlashSeparator,
		constants.ForwardSlashSeparator)

	if len(sanitizedFilePattern) == 0 {
		sanitizedFilePattern = constants.CaptureAll
	}

	sanitizedFileFormat := strings.ToLower(strings.TrimSpace(fileIOParams.FileFormat))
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
			return result, fmt.Errorf("Failed to read content for file %s: %v", match, err)
		}

		result[match] = content
	}

	return result, nil
}

func doReadFile(path string) (string, error) {
	handle, err := os.Open(path)
	if err != nil {
		return "", fmt.Errorf("Error opening file %s: %v", path, err)
	}

	bytes, err := io.ReadAll(handle)
	if err != nil {
		return "", fmt.Errorf("Error reading file %s: %v", path, err)
	}
	handle.Close()

	return string(bytes), nil
}

// out/map/<task>/partitions/partiton-<partition_key> -> partition_key
func GetPartitionKey(baseDirPath string) (int, error) {
	// get the last part of the file path
	parts := strings.Split(baseDirPath, "/")
	if len(parts) == 0 || !strings.HasPrefix(parts[len(parts)-1], constants.MapTaskOutputPartitionFolderPrefix) {
		return 0, fmt.Errorf("Invalid file path: %s", baseDirPath)
	}

	dirName := parts[len(parts)-1]
	segments := strings.Split(dirName, constants.HyphenSeparator)
	if len(segments) != 2 {
		return 0, fmt.Errorf("Invalid directory name: %s", dirName)
	}

	partitionKey, err := strconv.Atoi(segments[1])
	if err != nil {
		return 0, fmt.Errorf("Error parsing partition key from directory name %s: %v", dirName, err)
	}

	return partitionKey, nil
}
