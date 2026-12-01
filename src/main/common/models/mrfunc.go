package models

type MapFunc func(string, string) []KeyValue

type ReduceFunc func(string, []string) string
