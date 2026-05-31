package carbon

import (
	"fmt"
	"sync"
	"time"

	pb "github.com/heterocluster/hc-manager/proto"
)

type CarbonFootprint struct {
	JobID           string
	NodeID          string
	EnergyKWh       float64
	CarbonGrams     float64
	Level           pb.CarbonLevel
	Region          string
	IntensityFactor *IntensityFactor
	Timestamp       time.Time
}

type FootprintSummary struct {
	TotalCarbonGrams float64
	TotalEnergyKWh   float64
	ByLevel          map[pb.CarbonLevel]int
	Entries          []*CarbonFootprint
}

type FootprintFilter struct {
	JobID     string
	NodeID    string
	StartTime time.Time
	EndTime   time.Time
}

type CarbonTracker struct {
	provider IntensityProvider
	mu       sync.RWMutex
	records  []*CarbonFootprint
}

func NewCarbonTracker(provider IntensityProvider) *CarbonTracker {
	return &CarbonTracker{
		provider: provider,
		records:  make([]*CarbonFootprint, 0),
	}
}

func carbonLevel(grams float64) pb.CarbonLevel {
	switch {
	case grams < 100:
		return pb.CarbonLevel_CARBON_LEVEL_LOW
	case grams <= 500:
		return pb.CarbonLevel_CARBON_LEVEL_MEDIUM
	case grams <= 2000:
		return pb.CarbonLevel_CARBON_LEVEL_HIGH
	default:
		return pb.CarbonLevel_CARBON_LEVEL_CRITICAL
	}
}

func (t *CarbonTracker) CalculateFootprint(jobID, nodeID string, energyKWh float64, region string) (*CarbonFootprint, error) {
	factor, err := t.provider.GetIntensity(region)
	if err != nil {
		return nil, fmt.Errorf("calculate footprint: %w", err)
	}

	carbonGrams := energyKWh * factor.GramsCO2PerKWh
	level := carbonLevel(carbonGrams)

	footprint := &CarbonFootprint{
		JobID:           jobID,
		NodeID:          nodeID,
		EnergyKWh:       energyKWh,
		CarbonGrams:     carbonGrams,
		Level:           level,
		Region:          region,
		IntensityFactor: factor,
		Timestamp:       time.Now(),
	}

	t.mu.Lock()
	t.records = append(t.records, footprint)
	t.mu.Unlock()

	return footprint, nil
}

func (t *CarbonTracker) QueryFootprints(filter FootprintFilter) (*FootprintSummary, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()

	var entries []*CarbonFootprint
	for _, r := range t.records {
		if filter.JobID != "" && r.JobID != filter.JobID {
			continue
		}
		if filter.NodeID != "" && r.NodeID != filter.NodeID {
			continue
		}
		if !filter.StartTime.IsZero() && r.Timestamp.Before(filter.StartTime) {
			continue
		}
		if !filter.EndTime.IsZero() && r.Timestamp.After(filter.EndTime) {
			continue
		}
		entries = append(entries, r)
	}

	return buildSummary(entries), nil
}

func (t *CarbonTracker) AggregateByJob(jobID string) (*FootprintSummary, error) {
	return t.QueryFootprints(FootprintFilter{JobID: jobID})
}

func (t *CarbonTracker) AggregateByNode(nodeID string, start, end time.Time) (*FootprintSummary, error) {
	return t.QueryFootprints(FootprintFilter{NodeID: nodeID, StartTime: start, EndTime: end})
}

func buildSummary(entries []*CarbonFootprint) *FootprintSummary {
	summary := &FootprintSummary{
		ByLevel: make(map[pb.CarbonLevel]int),
	}
	for _, e := range entries {
		summary.TotalCarbonGrams += e.CarbonGrams
		summary.TotalEnergyKWh += e.EnergyKWh
		summary.ByLevel[e.Level]++
	}
	summary.Entries = entries
	return summary
}
