package config

import (
	"errors"
	"os"
	"strconv"

	"github.com/Na4chO/tp-escalabilidad/common"
)

type Config struct {
	MomHost           string
	MomPort           int
	InstanceID        string
	Instance          int
	ImageFetcherCount int
	BatchSize         int
	StateDir          string
}

func NewConfig() (*Config, error) {
	momPort, err := strconv.Atoi(os.Getenv("MOM_PORT"))
	if err != nil {
		return nil, errors.New("MOM_PORT environment variable is required and must be a number")
	}

	momHost := os.Getenv("MOM_HOST")
	if momHost == "" {
		return nil, errors.New("MOM_HOST environment variable is required")
	}

	instanceID := os.Getenv("INSTANCE_ID")
	instance, err := strconv.Atoi(instanceID)
	if err != nil {
		return nil, errors.New("INSTANCE_ID environment variable is required and must be a number")
	}

	imageFetcherCount, err := strconv.Atoi(os.Getenv("IMAGE_FETCHER_COUNT"))
	if err != nil {
		return nil, errors.New("IMAGE_FETCHER_COUNT environment variable is required")
	}

	batchSize, err := common.LoadBatchSize()
	if err != nil {
		return nil, err
	}

	stateDir := os.Getenv("STATE_DIR")
	if stateDir == "" {
		return nil, errors.New("STATE_DIR environment variable is required")
	}

	return &Config{
		MomHost:           momHost,
		MomPort:           momPort,
		InstanceID:        instanceID,
		Instance:          instance,
		ImageFetcherCount: imageFetcherCount,
		BatchSize:         batchSize,
		StateDir:          stateDir,
	}, nil
}
