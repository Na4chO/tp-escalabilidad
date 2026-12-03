package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/Na4chO/tp-escalabilidad/common"
)

const (
	DefaultClientTimeout        = 10 * time.Minute
	DefaultTimeoutCheckInterval = 30 * time.Second
	DefaultClientWriteTimeout   = 30 * time.Second
)

type Config struct {
	ServerID                   string
	ServerHost                 string
	ServerPort                 string
	MomHost                    string
	MomPort                    int
	BatchSize                  int
	MetadataFilterCount        int
	AbstractPreprocessingCount int
	ClientTimeout              time.Duration
	TimeoutCheckInterval       time.Duration
	ClientWriteTimeout         time.Duration
}

func NewConfig() (*Config, error) {
	serverID := os.Getenv("SERVER_ID")
	if serverID == "" {
		return nil, errors.New("SERVER_ID environment variable is required")
	}
	serverHost := os.Getenv("SERVER_HOST")
	if serverHost == "" {
		return nil, errors.New("SERVER_HOST environment variable is required")
	}

	serverPort := os.Getenv("SERVER_PORT")
	if serverPort == "" {
		return nil, errors.New("SERVER_PORT environment variable is required")
	}

	momPort, err := strconv.Atoi(os.Getenv("MOM_PORT"))
	if err != nil {
		return nil, errors.New("MOM_PORT environment variable is required and must be a number")
	}

	momHost := os.Getenv("MOM_HOST")
	if momHost == "" {
		return nil, errors.New("MOM_HOST environment variable is required")
	}

	batchSize, err := common.LoadBatchSize()
	if err != nil {
		return nil, err
	}

	metadataFilterCount, err := strconv.Atoi(os.Getenv("METADATA_FILTER_COUNT"))
	if err != nil || metadataFilterCount < 1 {
		return nil, errors.New("METADATA_FILTER_COUNT environment variable is required and must be a positive number")
	}

	abstractPreprocessingCount, err := strconv.Atoi(os.Getenv("ABSTRACT_PREPROCESSING_COUNT"))
	if err != nil || abstractPreprocessingCount < 1 {
		return nil, errors.New("ABSTRACT_PREPROCESSING_COUNT environment variable is required and must be a positive number")
	}

	clientTimeout, err := loadDuration("CLIENT_TIMEOUT", DefaultClientTimeout)
	if err != nil {
		return nil, err
	}

	timeoutCheckInterval, err := loadDuration("TIMEOUT_CHECK_INTERVAL", DefaultTimeoutCheckInterval)
	if err != nil {
		return nil, err
	}

	clientWriteTimeout, err := loadDuration("CLIENT_WRITE_TIMEOUT", DefaultClientWriteTimeout)
	if err != nil {
		return nil, err
	}

	return &Config{
		ServerID:                   serverID,
		ServerHost:                 serverHost,
		ServerPort:                 serverPort,
		MomHost:                    momHost,
		MomPort:                    momPort,
		BatchSize:                  batchSize,
		MetadataFilterCount:        metadataFilterCount,
		AbstractPreprocessingCount: abstractPreprocessingCount,
		ClientTimeout:              clientTimeout,
		TimeoutCheckInterval:       timeoutCheckInterval,
		ClientWriteTimeout:         clientWriteTimeout,
	}, nil
}

func loadDuration(name string, defaultValue time.Duration) (time.Duration, error) {
	value := os.Getenv(name)
	if value == "" {
		return defaultValue, nil
	}
	duration, err := time.ParseDuration(value)
	if err != nil || duration <= 0 {
		return 0, fmt.Errorf("%s must be a positive duration such as 30s or 10m, got %q", name, value)
	}
	return duration, nil
}
