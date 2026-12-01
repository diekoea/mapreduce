package registry

import (
	"fmt"
	"mapreduce/common/models"
	"strings"
)

var Mappers = map[string]models.MapFunc{}
var Reducers = map[string]models.ReduceFunc{}

func Get(appName string) (models.MapFunc, models.ReduceFunc, error) {
	key := strings.ToLower(appName)
	mapf, ok := Mappers[key]
	if !ok {
		return nil, nil, fmt.Errorf("No mapper registered for %s", key)
	}

	reducef, ok := Reducers[key]
	if !ok {
		return nil, nil, fmt.Errorf("No reducer registered for %s", key)
	}

	return mapf, reducef, nil
}
