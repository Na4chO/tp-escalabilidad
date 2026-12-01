package config

import (
	"errors"
	"os"
	"strconv"

	"github.com/Na4chO/tp-escalabilidad/common"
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

	return &Config{
		ServerID:                   serverID,
		ServerHost:                 serverHost,
		ServerPort:                 serverPort,
		MomHost:                    momHost,
		MomPort:                    momPort,
		BatchSize:                  batchSize,
		MetadataFilterCount:        metadataFilterCount,
		AbstractPreprocessingCount: abstractPreprocessingCount,
	}, nil
}
