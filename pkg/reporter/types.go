package reporter

import (
	"errors"
	"time"

	pb "github.com/heterocluster/hc-manager/proto"
)

var (
	ErrStartTimeRequired = errors.New("reporter: start_time is required in EnergyQuery")
	ErrEndTimeRequired   = errors.New("reporter: end_time is required in EnergyQuery")
)

type EnergyReport struct {
	NodeID         string
	PUE            float64
	FlopsPerWatt   float64
	TotalEnergyJ   float64
	TotalPowerWatts float64
	ITPowerWatts   float64
	CoolingPowerWatts float64
	PeriodStart    time.Time
	PeriodEnd      time.Time
	NodeBreakdown  []NodeEnergyEntry
}

type NodeEnergyEntry struct {
	NodeID       string
	PUE          float64
	FlopsPerWatt float64
	PowerWatts   float64
	EnergyJoules float64
}

type ReportConfig struct {
	DefaultTimeRange time.Duration
	MaxTimeRange     time.Duration
	AggregationWindow string
}

func DefaultReportConfig() ReportConfig {
	return ReportConfig{
		DefaultTimeRange:  24 * time.Hour,
		MaxTimeRange:      90 * 24 * time.Hour,
		AggregationWindow: "1h",
	}
}

func ValidateEnergyQuery(q *pb.EnergyQuery) error {
	if q.StartTime == 0 {
		return ErrStartTimeRequired
	}
	if q.EndTime == 0 {
		return ErrEndTimeRequired
	}
	start := time.Unix(q.StartTime, 0)
	end := time.Unix(q.EndTime, 0)
	if start.After(end) {
		return errors.New("reporter: start_time must be before end_time")
	}
	if end.Sub(start) > 90*24*time.Hour {
		return errors.New("reporter: time range exceeds maximum of 90 days")
	}
	return nil
}
