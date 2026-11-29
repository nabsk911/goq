package job

import (
	"encoding/json"
	"fmt"
)

type JobCreator func(config json.RawMessage) (Job, error)

type JobFactory struct {
	creators map[string]JobCreator
}

func NewJobFactory() *JobFactory {
	return &JobFactory{
		creators: make(map[string]JobCreator),
	}
}

func (f *JobFactory) Register(jobType string, creator JobCreator) {
	f.creators[jobType] = creator
}

func (f *JobFactory) Create(jobType string, config json.RawMessage) (Job, error) {
	creator, ok := f.creators[jobType]
	if !ok {
		return nil, fmt.Errorf("no creator registered for job typ: %s", jobType)
	}

	return creator(config)
}
