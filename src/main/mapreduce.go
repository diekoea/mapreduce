package mapreduce

import (
	"mapreduce/common/constants"
	"mapreduce/common/models"
	"time"
)

var coordinator *Coordinator

func MapReduce(mrSpec *models.MapReduceSpec) {
	coordinator = InitCoordinator(mrSpec);

	for !coordinator.Done() {
		time.Sleep(constants.FiveSeconds)
	}
}
