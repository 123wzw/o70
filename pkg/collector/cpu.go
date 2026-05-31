package collector

import (
	"bufio"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

const rdtMonBase = "/sys/fs/resctrl/mon_data"

type CPUCollector struct{}

func NewCPUCollector() *CPUCollector {
	return &CPUCollector{}
}

func (c *CPUCollector) Name() string {
	return "cpu"
}

func (c *CPUCollector) Collect() (interface{}, error) {
	return c.CollectCPU()
}

// CollectCPU reads CPU utilization from /proc/stat and LLC occupancy from
// Intel RDT (Resource Director Technology) monitoring groups.
func (c *CPUCollector) CollectCPU() (*CPUMetrics, error) {
	m := &CPUMetrics{Timestamp: time.Now()}

	util, err := readCPUUtil()
	if err == nil {
		m.CPUUtil = util
	}

	rdt, err := c.ReadRDT()
	if err == nil {
		for k, v := range rdt {
			if strings.HasSuffix(k, "/llc_occupancy") {
				m.LLCOccupancy = v
				break
			}
		}
	}

	return m, nil
}

// ReadRDT reads Intel RDT monitoring data from the resctrl filesystem.
// It walks all monitoring groups under /sys/fs/resctrl/mon_data/ and
// aggregates llc_occupancy and mbm_local_bytes values.
//
// Returns a map where keys are metric names (prefixed with group name)
// and values are the raw counter values.
func (c *CPUCollector) ReadRDT() (map[string]uint64, error) {
	result := make(map[string]uint64)

	entries, err := os.ReadDir(rdtMonBase)
	if err != nil {
		return nil, fmt.Errorf("cannot read RDT mon_data: %w", err)
	}

	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		groupName := entry.Name()
		groupPath := filepath.Join(rdtMonBase, groupName)

		if llc, err := readRDTCounter(filepath.Join(groupPath, "llc_occupancy")); err == nil {
			result[groupName+"/llc_occupancy"] = llc
		}
		if mbm, err := readRDTCounter(filepath.Join(groupPath, "mbm_local_bytes")); err == nil {
			result[groupName+"/mbm_local_bytes"] = mbm
		}
		if mbm, err := readRDTCounter(filepath.Join(groupPath, "mbm_total_bytes")); err == nil {
			result[groupName+"/mbm_total_bytes"] = mbm
		}
	}

	if len(result) == 0 {
		return nil, fmt.Errorf("no RDT monitoring data found")
	}

	return result, nil
}

func readRDTCounter(path string) (uint64, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return 0, err
	}
	val, err := strconv.ParseUint(strings.TrimSpace(string(data)), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid RDT counter in %s: %w", path, err)
	}
	return val, nil
}

// readCPUUtil computes overall CPU utilization from /proc/stat
// using the standard (user+nice+system) / total formula.
func readCPUUtil() (float64, error) {
	f, err := os.Open("/proc/stat")
	if err != nil {
		return 0, fmt.Errorf("cannot open /proc/stat: %w", err)
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	if !scanner.Scan() {
		return 0, fmt.Errorf("/proc/stat is empty")
	}

	line := scanner.Text()
	if !strings.HasPrefix(line, "cpu ") {
		return 0, fmt.Errorf("unexpected /proc/stat format")
	}

	fields := strings.Fields(line)
	if len(fields) < 5 {
		return 0, fmt.Errorf("/proc/stat cpu line has too few fields")
	}

	var vals []uint64
	for _, f := range fields[1:] {
		v, err := strconv.ParseUint(f, 10, 64)
		if err != nil {
			return 0, fmt.Errorf("invalid value in /proc/stat: %w", err)
		}
		vals = append(vals, v)
	}

	user := vals[0]
	nice := vals[1]
	system := vals[2]
	idle := vals[3]

	total := uint64(0)
	for _, v := range vals {
		total += v
	}

	if total == 0 {
		return 0, nil
	}

	active := user + nice + system
	return float64(active) / float64(total) * 100.0, nil
}
