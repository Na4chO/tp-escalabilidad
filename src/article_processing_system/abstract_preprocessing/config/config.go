package config

import (
	"errors"
	"os"
	"path/filepath"
	"strconv"

	"github.com/Na4chO/tp-escalabilidad/common"
)

type Config struct {
	MomHost                  string
	MomPort                  int
	InstanceID               string
	Instance                 int
	FrequencyCollectorAmount int
	AverageCalculatorAmount  int
	WordCounterAmount        int
	BatchSize                int
	WordsSyncStateDir        string
	From2021SyncStateDir     string
	Until2020SyncStateDir    string
	Instances                int
	ClientsStateDir          string
	SnapshotInterval         int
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

	frequencyCollectorAmount, err := loadAmount("FREQUENCY_COLLECTOR_AMOUNT")
	if err != nil {
		return nil, err
	}

	averageCalculatorAmount, err := loadAmount("AVERAGE_CALCULATOR_AMOUNT")
	if err != nil {
		return nil, err
	}

	wordCounterAmount, err := loadAmount("WORD_COUNTER_AMOUNT")
	if err != nil {
		return nil, err
	}

	batchSize, err := common.LoadBatchSize()
	if err != nil {
		return nil, err
	}

	stateDir := os.Getenv("STATE_DIR")
	if stateDir == "" {
		return nil, errors.New("STATE_DIR environment variable is required")
	}

	instances, err := loadAmount("INSTANCES")
	if err != nil {
		return nil, err
	}

	snapshotInterval, err := loadAmount("SNAPSHOT_INTERVAL")
	if err != nil {
		return nil, err
	}

	return &Config{
		MomHost:                  momHost,
		MomPort:                  momPort,
		InstanceID:               instanceID,
		Instance:                 instance,
		FrequencyCollectorAmount: frequencyCollectorAmount,
		AverageCalculatorAmount:  averageCalculatorAmount,
		WordCounterAmount:        wordCounterAmount,
		BatchSize:                batchSize,
		WordsSyncStateDir:        filepath.Join(stateDir, "words_sync"),
		From2021SyncStateDir:     filepath.Join(stateDir, "from_2021_sync"),
		Until2020SyncStateDir:    filepath.Join(stateDir, "until_2020_sync"),
		Instances:                instances,
		ClientsStateDir:          filepath.Join(stateDir, "clients"),
		SnapshotInterval:         snapshotInterval,
	}, nil
}

func loadAmount(name string) (int, error) {
	value, err := strconv.Atoi(os.Getenv(name))
	if err != nil || value < 1 {
		return 0, errors.New(name + " environment variable is required and must be a positive number")
	}
	return value, nil
}
