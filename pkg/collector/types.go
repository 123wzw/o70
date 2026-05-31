package collector

import "time"

type GPUMetrics struct {
	Index       int
	UUID        string
	Name        string
	DriverVer   string
	GPUUtil     float64
	MemUsedMB   float64
	MemTotalMB  float64
	TempC       float64
	PowerW      float64
	PowerLimitW float64
	ECCErrors   uint64
	Timestamp   time.Time
}

type CPUMetrics struct {
	CPUUtil    float64
	LLCOccupancy uint64
	PerCoreUtil []float64
	Timestamp  time.Time
}

type FPGAMetrics struct {
	DeviceAddr       string
	TempC            float64
	PowerW           float64
	BitstreamLoaded  bool
	BitstreamID      string
	PciReady         bool
	PciLinkUp        bool
	PciDriverLoaded  string
	PciErrorDetail   string
	Timestamp        time.Time
}

type NodeMetrics struct {
	NodeName  string
	GPUs      []GPUMetrics
	CPU       *CPUMetrics
	FPGAs     []FPGAMetrics
	Timestamp time.Time
}

type Collector interface {
	Name() string
	Collect() (interface{}, error)
}
