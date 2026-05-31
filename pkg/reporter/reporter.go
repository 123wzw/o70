package reporter

import (
	"fmt"
	"time"

	pb "github.com/heterocluster/hc-manager/proto"
	"github.com/heterocluster/hc-manager/pkg/storage"
)

type Reporter struct {
	influxDB *storage.InfluxDBClient
	config   ReportConfig
}

func NewReporter(influxDB *storage.InfluxDBClient, config ReportConfig) *Reporter {
	return &Reporter{
		influxDB: influxDB,
		config:   config,
	}
}

func (r *Reporter) GenerateReport(query *pb.EnergyQuery) (*EnergyReport, error) {
	if err := ValidateEnergyQuery(query); err != nil {
		return nil, err
	}

	start := time.Unix(query.StartTime, 0)
	end := time.Unix(query.EndTime, 0)
	nodeID := query.NodeId

	report := &EnergyReport{
		NodeID:      nodeID,
		PeriodStart: start,
		PeriodEnd:   end,
	}

	var totalPowerSum float64
	var itPowerSum float64
	var coolingPowerSum float64
	var pointCount int64

	err := r.influxDB.QueryEnergyDataStreaming(nodeID, start, end, func(point *storage.TimeSeriesPoint) error {
		totalPowerSum += point.Value
		pointCount++

		if field, ok := point.Tags["_field"]; ok {
			switch field {
			case "it_power_watts":
				itPowerSum += point.Value
			case "cooling_power_watts":
				coolingPowerSum += point.Value
			}
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("reporter: streaming query failed: %w", err)
	}

	if pointCount == 0 {
		return report, nil
	}

	report.TotalPowerWatts = totalPowerSum / float64(pointCount)
	report.ITPowerWatts = itPowerSum / float64(pointCount)
	report.CoolingPowerWatts = coolingPowerSum / float64(pointCount)

	duration := end.Sub(start).Seconds()
	report.TotalEnergyJ = report.TotalPowerWatts * duration

	report.PUE = calculatePUE(report.TotalPowerWatts, report.ITPowerWatts)
	report.FlopsPerWatt = calculateFlopsPerWatt(report.ITPowerWatts, pointCount)

	report.NodeBreakdown = []NodeEnergyEntry{
		{
			NodeID:       nodeID,
			PUE:          report.PUE,
			FlopsPerWatt: report.FlopsPerWatt,
			PowerWatts:   report.TotalPowerWatts,
			EnergyJoules: report.TotalEnergyJ,
		},
	}

	return report, nil
}

func calculatePUE(totalPower, itPower float64) float64 {
	if itPower <= 0 {
		return 0
	}
	return totalPower / itPower
}

func calculateFlopsPerWatt(itPower float64, sampleCount int64) float64 {
	if itPower <= 0 || sampleCount <= 0 {
		return 0
	}
	estimatedFlops := float64(sampleCount) * 1e9
	return estimatedFlops / itPower
}

func formatReport(report *EnergyReport) string {
	return fmt.Sprintf(
		"Energy Report for %s\n"+
			"Period: %s ~ %s\n"+
			"PUE: %.2f\n"+
			"Flops/Watt: %.2e\n"+
			"Total Energy: %.2f J\n"+
			"Total Power: %.2f W\n"+
			"IT Power: %.2f W\n"+
			"Cooling Power: %.2f W\n",
		report.NodeID,
		report.PeriodStart.Format(time.RFC3339),
		report.PeriodEnd.Format(time.RFC3339),
		report.PUE,
		report.FlopsPerWatt,
		report.TotalEnergyJ,
		report.TotalPowerWatts,
		report.ITPowerWatts,
		report.CoolingPowerWatts,
	)
}
