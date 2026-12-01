package registry

import (
	"fmt"
	"mapreduce/common/models"
)

var Mappers = map[string]models.MapFunc{}
var Reducers = map[string]models.ReduceFunc{}

func Get(appName string) (models.MapFunc, models.ReduceFunc, error) {
	mapf, ok := Mappers[appName]
	if !ok {
		return nil, nil, fmt.Errorf("No mapper registered for %s", appName)
	}

	reducef, ok := Reducers[appName]
	if !ok {
		return nil, nil, fmt.Errorf("No reducer registered for %s", appName)
	}

	return mapf, reducef, nil
}
