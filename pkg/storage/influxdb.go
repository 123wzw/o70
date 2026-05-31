package storage

import (
	"context"
	"fmt"
	"time"

	influxdb2 "github.com/influxdata/influxdb-client-go/v2"
	"github.com/influxdata/influxdb-client-go/v2/api"
)

const pageSize = 1000

type InfluxDBClient struct {
	client   influxdb2.Client
	queryAPI api.QueryAPI
	org      string
	bucket   string
}

func NewInfluxDBClient(url, token, org, bucket string) *InfluxDBClient {
	client := influxdb2.NewClient(url, token)
	return &InfluxDBClient{
		client:   client,
		queryAPI: client.QueryAPI(org),
		org:      org,
		bucket:   bucket,
	}
}

func (c *InfluxDBClient) Close() {
	c.client.Close()
}

func (c *InfluxDBClient) QueryEnergyData(nodeID string, start, end time.Time) (*EnergyDataSet, error) {
	if err := ValidateTimeRange(start, end); err != nil {
		return nil, err
	}

	flux := fmt.Sprintf(
		`from(bucket: "%s")
  |> range(start: %s, stop: %s)
  |> filter(fn: (r) => r["_measurement"] == "energy")
  |> filter(fn: (r) => r["node_id"] == "%s")`,
		c.bucket,
		start.Format(time.RFC3339),
		end.Format(time.RFC3339),
		nodeID,
	)

	result, err := c.queryAPI.Query(context.Background(), flux)
	if err != nil {
		return nil, fmt.Errorf("storage: influxdb query failed: %w", err)
	}
	defer result.Close()

	ds := &EnergyDataSet{NodeID: nodeID}
	for result.Next() {
		record := result.Record()
		point := TimeSeriesPoint{
			Timestamp: record.Time(),
			Value:     getFloatValue(record),
			Tags:      record.Values(),
		}
		ds.Points = append(ds.Points, point)
	}
	if result.Err() != nil {
		return nil, fmt.Errorf("storage: influxdb result iteration error: %w", result.Err())
	}

	c.aggregateTotals(ds)
	return ds, nil
}

func (c *InfluxDBClient) QueryEnergyDataStreaming(nodeID string, start, end time.Time, callback func(*TimeSeriesPoint) error) error {
	if err := ValidateTimeRange(start, end); err != nil {
		return err
	}

	offset := 0
	for {
		flux := fmt.Sprintf(
			`from(bucket: "%s")
  |> range(start: %s, stop: %s)
  |> filter(fn: (r) => r["_measurement"] == "energy")
  |> filter(fn: (r) => r["node_id"] == "%s")
  |> limit(n: %d, offset: %d)`,
			c.bucket,
			start.Format(time.RFC3339),
			end.Format(time.RFC3339),
			nodeID,
			pageSize,
			offset,
		)

		result, err := c.queryAPI.Query(context.Background(), flux)
		if err != nil {
			return fmt.Errorf("storage: influxdb streaming query failed at offset %d: %w", offset, err)
		}

		rowsInPage := 0
		for result.Next() {
			rowsInPage++
			record := result.Record()
			point := &TimeSeriesPoint{
				Timestamp: record.Time(),
				Value:     getFloatValue(record),
				Tags:      record.Values(),
			}
			if err := callback(point); err != nil {
				result.Close()
				return fmt.Errorf("storage: callback error at offset %d: %w", offset, err)
			}
		}
		result.Close()

		if result.Err() != nil {
			return fmt.Errorf("storage: influxdb streaming result error at offset %d: %w", offset, result.Err())
		}

		if rowsInPage < pageSize {
			break
		}
		offset += pageSize
	}

	return nil
}

func (c *InfluxDBClient) QueryAggregated(nodeID string, start, end time.Time, window string) (*EnergyDataSet, error) {
	if err := ValidateTimeRange(start, end); err != nil {
		return nil, err
	}

	flux := fmt.Sprintf(
		`from(bucket: "%s")
  |> range(start: %s, stop: %s)
  |> filter(fn: (r) => r["_measurement"] == "energy")
  |> filter(fn: (r) => r["node_id"] == "%s")
  |> aggregateWindow(every: %s, fn: mean, createEmpty: false)`,
		c.bucket,
		start.Format(time.RFC3339),
		end.Format(time.RFC3339),
		nodeID,
		window,
	)

	result, err := c.queryAPI.Query(context.Background(), flux)
	if err != nil {
		return nil, fmt.Errorf("storage: influxdb aggregated query failed: %w", err)
	}
	defer result.Close()

	ds := &EnergyDataSet{NodeID: nodeID}
	for result.Next() {
		record := result.Record()
		point := TimeSeriesPoint{
			Timestamp: record.Time(),
			Value:     getFloatValue(record),
			Tags:      record.Values(),
		}
		ds.Points = append(ds.Points, point)
	}
	if result.Err() != nil {
		return nil, fmt.Errorf("storage: influxdb aggregated result error: %w", result.Err())
	}

	c.aggregateTotals(ds)
	return ds, nil
}

func (c *InfluxDBClient) aggregateTotals(ds *EnergyDataSet) {
	for _, p := range ds.Points {
		ds.TotalPowerWatts += p.Value
		if field, ok := p.Tags["_field"]; ok {
			switch field {
			case "it_power_watts":
				ds.ITPowerWatts += p.Value
			case "cooling_power_watts":
				ds.CoolingPowerWatts += p.Value
			}
		}
	}
	if len(ds.Points) > 0 {
		ds.TotalPowerWatts /= float64(len(ds.Points))
		ds.ITPowerWatts /= float64(len(ds.Points))
		ds.CoolingPowerWatts /= float64(len(ds.Points))
	}
}

func getFloatValue(record *api.QueryTableRecord) float64 {
	val, ok := record.Value().(float64)
	if !ok {
		return 0
	}
	return val
}
