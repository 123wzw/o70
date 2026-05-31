package collector

import (
	"context"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/heterocluster/hc-manager/pkg/storage"
)

type Manager struct {
	gpu  *GPUCollector
	fpga *FPGACollector
	cpu  *CPUCollector
}

func NewManager() *Manager {
	return &Manager{
		gpu:  NewGPUCollector(),
		fpga: NewFPGACollector(),
		cpu:  NewCPUCollector(),
	}
}

func (m *Manager) GPUCollector() *GPUCollector {
	return m.gpu
}

func (m *Manager) FPGACollector() *FPGACollector {
	return m.fpga
}

func (m *Manager) CPUCollector() *CPUCollector {
	return m.cpu
}

func (m *Manager) CollectAll() (*NodeMetrics, error) {
	hostname, _ := os.Hostname()
	nm := &NodeMetrics{
		NodeName:  hostname,
		Timestamp: time.Now(),
	}

	var errs []string

	gpus, err := m.gpu.Collect()
	if err != nil {
		errs = append(errs, fmt.Sprintf("gpu: %v", err))
	} else if gpus != nil {
		nm.GPUs = gpus.([]GPUMetrics)
	}

	cpu, err := m.cpu.Collect()
	if err != nil {
		errs = append(errs, fmt.Sprintf("cpu: %v", err))
	} else if cpu != nil {
		nm.CPU = cpu.(*CPUMetrics)
	}

	if len(errs) > 0 {
		return nm, fmt.Errorf("partial collection failures: %v", errs)
	}

	return nm, nil
}

type MetricsSnapshot struct {
	CpuUsage       float64
	GpuUsage       float64
	GpuMemoryUsage float64
	PowerWatts     float64
	EnergyJoules   float64
	Timestamp      time.Time
}

type Collector struct {
	nodeID string
	mgr    *Manager
	store  *storage.EtcdStore
	mu     sync.RWMutex
	latest map[string]*MetricsSnapshot
}

func New(nodeID string, store *storage.EtcdStore) *Collector {
	return &Collector{
		nodeID: nodeID,
		mgr:    NewManager(),
		store:  store,
		latest: make(map[string]*MetricsSnapshot),
	}
}

func (c *Collector) Collect(ctx context.Context) {
	metrics, err := c.mgr.CollectAll()
	if err != nil {
		return
	}

	snapshot := &MetricsSnapshot{
		Timestamp: time.Now(),
	}

	if metrics.CPU != nil {
		snapshot.CpuUsage = metrics.CPU.CPUUtil / 100.0
	}

	if len(metrics.GPUs) > 0 {
		var totalUtil, totalMemUtil, totalPower float64
		for _, g := range metrics.GPUs {
			totalUtil += g.GPUUtil
			if g.MemTotalMB > 0 {
				totalMemUtil += g.MemUsedMB / g.MemTotalMB
			}
			totalPower += g.PowerW
		}
		snapshot.GpuUsage = totalUtil / float64(len(metrics.GPUs)) / 100.0
		snapshot.GpuMemoryUsage = totalMemUtil / float64(len(metrics.GPUs))
		snapshot.PowerWatts = totalPower
	}

	c.mu.Lock()
	c.latest[c.nodeID] = snapshot
	c.mu.Unlock()
}

func (c *Collector) LatestMetrics(jobID string) *MetricsSnapshot {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if snap, ok := c.latest[c.nodeID]; ok {
		return snap
	}
	return nil
}
