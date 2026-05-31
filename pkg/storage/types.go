package storage

import (
	"errors"
	"time"
)

var (
	ErrTimeRangeRequired = errors.New("storage: start time is required, query without time range is forbidden")
	ErrTimeRangeTooLarge = errors.New("storage: time range exceeds maximum of 90 days")
	ErrInvalidTimeRange  = errors.New("storage: start time must be before end time")
)

const MaxQueryRangeDays = 90

type TimeSeriesPoint struct {
	Timestamp time.Time
	Value     float64
	Tags      map[string]string
}

type EnergyDataSet struct {
	NodeID          string
	TotalPowerWatts float64
	ITPowerWatts    float64
	CoolingPowerWatts float64
	Points          []TimeSeriesPoint
}

type StorageConfig struct {
	InfluxDBURL   string
	InfluxDBToken string
	InfluxDBOrg   string
	InfluxDBBucket string

	PostgresDSN string

	EtcdEndpoints []string
}

func ValidateTimeRange(start, end time.Time) error {
	if start.IsZero() {
		return ErrTimeRangeRequired
	}
	if end.IsZero() {
		end = time.Now()
	}
	if start.After(end) {
		return ErrInvalidTimeRange
	}
	if end.Sub(start) > MaxQueryRangeDays*24*time.Hour {
		return ErrTimeRangeTooLarge
	}
	return nil
}

func DefaultTimeRange() (start, end time.Time) {
	end = time.Now()
	start = end.Add(-24 * time.Hour)
	return
}
