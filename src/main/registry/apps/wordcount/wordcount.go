package wordcount

import (
	"mapreduce/common/models"
	"mapreduce/registry"
	"strconv"
	"strings"
	"unicode"
)

func init() {
	registry.Mappers["wordcount"] = Map
	registry.Reducers["wordcount"] = Reduce
}

func Map(filename string, content string) []models.KeyValue {
	words := strings.FieldsFunc(
		content,
		func(r rune) bool {
			return !unicode.IsLetter(r)
		},
	)

	kvs := make([]models.KeyValue, 0, len(words))
	for _, word := range words {
		kvs = append(kvs, models.KeyValue{Key: word, Value: "1"})
	}
	return kvs
}

func Reduce(key string, values []string) string {
	return strconv.Itoa(len(values))
}
