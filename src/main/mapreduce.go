package mapreduce

import (
	"fmt"
	"mapreduce/common/constants"
	"mapreduce/common/models"
	"time"
)

var coordinator *Coordinator

func MapReduce(mrSpec *models.MapReduceSpec) {
	coordinator, err := InitCoordinator(mrSpec)
	if err != nil {
		panic(fmt.Errorf("Failed to initialize coordinator: %v", err))
	}

	for !coordinator.Done() {
		time.Sleep(constants.FiveSeconds)
	}
}
