package config

import (
	"errors"
	"os"
	"path/filepath"
	"strconv"

	"github.com/Na4chO/tp-escalabilidad/common"
)

type Config struct {
	MomHost             string
	MomPort             int
	InstanceID          string
	Instance            int
	Instances           int
	ImageFetcherCount   int
	BatchSize           int
	SnapshotInterval    int
	ClientsStateDir     string
	ResultsSyncStateDir string
	ImagesSyncStateDir  string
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

	instances, err := strconv.Atoi(os.Getenv("INSTANCES"))
	if err != nil || instances < 1 {
		return nil, errors.New("INSTANCES environment variable is required and must be a positive number")
	}

	snapshotInterval, err := strconv.Atoi(os.Getenv("SNAPSHOT_INTERVAL"))
	if err != nil || snapshotInterval < 1 {
		return nil, errors.New("SNAPSHOT_INTERVAL environment variable is required and must be a positive number")
	}

	return &Config{
		MomHost:             momHost,
		MomPort:             momPort,
		InstanceID:          instanceID,
		Instance:            instance,
		Instances:           instances,
		ImageFetcherCount:   imageFetcherCount,
		BatchSize:           batchSize,
		SnapshotInterval:    snapshotInterval,
		ClientsStateDir:     filepath.Join(stateDir, "clients"),
		ResultsSyncStateDir: filepath.Join(stateDir, "results_sync"),
		ImagesSyncStateDir:  filepath.Join(stateDir, "images_sync"),
	}, nil
}
