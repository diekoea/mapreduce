package main

import (
	"flag"
	"log"
	"mapreduce"
	"mapreduce/registry"
	_ "mapreduce/registry/apps"
	"os"
)

func main() {
	appName := flag.String("app", "WordCount", "Registered app name")
	id := flag.Int("Id", os.Getpid(), "Unique worker Id")
	flag.Parse()

	mapf, reducef, err := registry.Get(*appName)
	if err != nil {
		log.Fatalf("Error: %v", err)
	}

	done := mapreduce.Start(*id, mapf, reducef)
	if err := <-done; err != nil {
		log.Fatalf("Worker %d failed: %v", *id, err)
	}
}
