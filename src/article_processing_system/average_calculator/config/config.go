package config

import (
	"errors"
	"os"
	"path/filepath"
	"strconv"
)

type Config struct {
	ID               int
	Instances        int
	MomHost          string
	MomPort          int
	SnapshotInterval int
	ClientsStateDir  string
}

func NewConfig() (*Config, error) {
	id, err := strconv.Atoi(os.Getenv("ID"))
	if err != nil || id < 0 {
		return nil, errors.New("ID environment variable is required and must be a non-negative number")
	}

	instances, err := strconv.Atoi(os.Getenv("INSTANCES"))
	if err != nil || instances <= id {
		return nil, errors.New("INSTANCES environment variable is required and must be a number greater than ID")
	}

	momPort, err := strconv.Atoi(os.Getenv("MOM_PORT"))
	if err != nil {
		return nil, errors.New("MOM_PORT environment variable is required and must be a number")
	}

	momHost := os.Getenv("MOM_HOST")
	if momHost == "" {
		return nil, errors.New("MOM_HOST environment variable is required")
	}

	stateDir := os.Getenv("STATE_DIR")
	if stateDir == "" {
		return nil, errors.New("STATE_DIR environment variable is required")
	}

	snapshotInterval, err := strconv.Atoi(os.Getenv("SNAPSHOT_INTERVAL"))
	if err != nil || snapshotInterval < 1 {
		return nil, errors.New("SNAPSHOT_INTERVAL environment variable is required and must be a positive number")
	}

	return &Config{
		ID:               id,
		Instances:        instances,
		MomHost:          momHost,
		MomPort:          momPort,
		SnapshotInterval: snapshotInterval,
		ClientsStateDir:  filepath.Join(stateDir, "clients"),
	}, nil
}
