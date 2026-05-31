package proto

type DeviceType int32

const (
	DeviceType_DEVICE_TYPE_UNSPECIFIED DeviceType = 0
	DeviceType_DEVICE_TYPE_CPU         DeviceType = 1
	DeviceType_DEVICE_TYPE_GPU         DeviceType = 2
	DeviceType_DEVICE_TYPE_FPGA        DeviceType = 3
)

type JobState int32

const (
	JobState_JOB_STATE_UNSPECIFIED JobState = 0
	JobState_JOB_STATE_PENDING     JobState = 1
	JobState_JOB_STATE_RUNNING     JobState = 2
	JobState_JOB_STATE_COMPLETED   JobState = 3
	JobState_JOB_STATE_FAILED      JobState = 4
	JobState_JOB_STATE_CANCELLED   JobState = 5
)

type NodeState int32

const (
	NodeState_NODE_STATE_UNSPECIFIED NodeState = 0
	NodeState_NODE_STATE_ONLINE      NodeState = 1
	NodeState_NODE_STATE_OFFLINE     NodeState = 2
	NodeState_NODE_STATE_DRAINING    NodeState = 3
	NodeState_NODE_STATE_ERROR       NodeState = 4
)

type CarbonLevel int32

const (
	CarbonLevel_CARBON_LEVEL_UNSPECIFIED CarbonLevel = 0
	CarbonLevel_CARBON_LEVEL_LOW         CarbonLevel = 1
	CarbonLevel_CARBON_LEVEL_MEDIUM      CarbonLevel = 2
	CarbonLevel_CARBON_LEVEL_HIGH        CarbonLevel = 3
	CarbonLevel_CARBON_LEVEL_CRITICAL    CarbonLevel = 4
)

type BudgetPeriod int32

const (
	BudgetPeriod_BUDGET_PERIOD_UNSPECIFIED BudgetPeriod = 0
	BudgetPeriod_BUDGET_PERIOD_DAILY       BudgetPeriod = 1
	BudgetPeriod_BUDGET_PERIOD_MONTHLY     BudgetPeriod = 2
)

type FpgaUpdatePhase int32

const (
	FpgaUpdatePhase_FPGA_UPDATE_PHASE_UNSPECIFIED         FpgaUpdatePhase = 0
	FpgaUpdatePhase_FPGA_UPDATE_PHASE_SAVE_CONTEXT        FpgaUpdatePhase = 1
	FpgaUpdatePhase_FPGA_UPDATE_PHASE_LOAD_BITSTREAM      FpgaUpdatePhase = 2
	FpgaUpdatePhase_FPGA_UPDATE_PHASE_RESTORE_CONTEXT     FpgaUpdatePhase = 3
	FpgaUpdatePhase_FPGA_UPDATE_PHASE_VERIFY              FpgaUpdatePhase = 4
	FpgaUpdatePhase_FPGA_UPDATE_PHASE_COMPLETED           FpgaUpdatePhase = 5
	FpgaUpdatePhase_FPGA_UPDATE_PHASE_ROLLING_BACK        FpgaUpdatePhase = 6
	FpgaUpdatePhase_FPGA_UPDATE_PHASE_ROLLBACK_COMPLETED  FpgaUpdatePhase = 7
	FpgaUpdatePhase_FPGA_UPDATE_PHASE_FAILED              FpgaUpdatePhase = 8
)

type DeviceInfo struct {
	Type        DeviceType
	Model       string
	Count       uint32
	MemoryBytes uint64
	Attributes  map[string]string
}

func (x *DeviceInfo) GetType() DeviceType {
	if x != nil {
		return x.Type
	}
	return DeviceType_DEVICE_TYPE_UNSPECIFIED
}

func (x *DeviceInfo) GetCount() uint32 {
	if x != nil {
		return x.Count
	}
	return 0
}

type NodeInfo struct {
	NodeId           string
	Hostname         string
	IpAddress        string
	State            NodeState
	Devices          []*DeviceInfo
	TotalMemoryBytes uint64
	CpuCores         uint32
	Labels           map[string]string
}

func (x *NodeInfo) GetState() NodeState {
	if x != nil {
		return x.State
	}
	return NodeState_NODE_STATE_UNSPECIFIED
}

func (x *NodeInfo) GetTotalMemoryBytes() uint64 {
	if x != nil {
		return x.TotalMemoryBytes
	}
	return 0
}

func (x *NodeInfo) GetCpuCores() uint32 {
	if x != nil {
		return x.CpuCores
	}
	return 0
}

func (x *NodeInfo) GetDevices() []*DeviceInfo {
	if x != nil {
		return x.Devices
	}
	return nil
}

type DeviceAffinity struct {
	DeviceType     DeviceType
	MinCount       uint32
	MinMemoryBytes uint64
	ModelPattern   string
	Mandatory      bool
}

type JobSpec struct {
	JobId         string
	Name          string
	User          string
	Affinities    []*DeviceAffinity
	Command       string
	Env           map[string]string
	Priority      uint32
	SchedulerHint string
}

func (x *JobSpec) GetJobId() string {
	if x != nil {
		return x.JobId
	}
	return ""
}

type JobStatus struct {
	JobId            string
	State            JobState
	AssignedNodeId   string
	AllocatedDevices []*DeviceInfo
	SubmittedAt      int64
	StartedAt        int64
	FinishedAt       int64
	ErrorMessage     string
}

func (x *JobStatus) GetState() JobState {
	if x != nil {
		return x.State
	}
	return JobState_JOB_STATE_UNSPECIFIED
}

type TopologyRequest struct {
	IncludeOffline bool
}

type TopologyResponse struct {
	Nodes     []*NodeInfo
	Timestamp int64
}

type SubmitRequest struct {
	Spec *JobSpec
}

type SubmitResponse struct {
	JobId   string
	Accepted bool
	Message string
}

type MonitorRequest struct {
	JobId  string
	Stream bool
}

type MonitorResponse struct {
	Status         *JobStatus
	CpuUsage       float64
	GpuUsage       float64
	GpuMemoryUsage float64
	PowerWatts     float64
	EnergyJoules   float64
	Timestamp      int64
	CarbonFootprint *CarbonFootprint
}

type DiagnoseRequest struct {
	NodeId      string
	DeviceTypes []DeviceType
	DeepCheck   bool
}

type DiagnoseResult struct {
	NodeId      string
	Healthy     bool
	Diagnostics []*DeviceDiagnostic
	Timestamp   int64
}

type DeviceDiagnostic struct {
	DeviceType DeviceType
	DeviceId   string
	Healthy    bool
	Message    string
	Details    map[string]string
}

type EnergyQuery struct {
	NodeId      string
	StartTime   int64
	EndTime     int64
	Granularity string
}

type EnergyData struct {
	NodeId           string
	Pue              float64
	FlopsPerWatt     float64
	TotalPowerWatts  float64
	ItPowerWatts     float64
	CoolingPowerWatts float64
	Points           []*TimeSeriesPoint
}

type TimeSeriesPoint struct {
	Timestamp int64
	Value     float64
	Tags      map[string]string
}

type PciStatus struct {
	DeviceAddress string
	Ready         bool
	LinkUp        bool
	DriverLoaded  string
	ErrorDetail   string
}

type CarbonIntensityFactor struct {
	Region         string
	GramsCo2PerKwh float64
	Source         string
	UpdatedAt      int64
}

type CarbonFootprint struct {
	JobId           string
	NodeId          string
	EnergyKwh       float64
	CarbonGrams     float64
	Level           CarbonLevel
	Region          string
	IntensityFactor *CarbonIntensityFactor
	Timestamp       int64
}

type QueryCarbonFootprintRequest struct {
	JobId     string
	NodeId    string
	StartTime int64
	EndTime   int64
}

type QueryCarbonFootprintResponse struct {
	Footprints      []*CarbonFootprint
	TotalCarbonGrams float64
	TotalEnergyKwh   float64
}

type FpgaTaskContext struct {
	TaskId          string
	DeviceAddress   string
	BitstreamId     string
	RegisterSnapshot []byte
	MemorySnapshot  []byte
	Metadata        map[string]string
	SavedAt         int64
}

type FpgaHotUpdateRequest struct {
	NodeId                string
	DeviceAddress         string
	NewBitstreamData      []byte
	NewBitstreamId        string
	AutoRollbackOnFailure bool
	RollbackTimeoutSeconds int32
}

type FpgaHotUpdateProgress struct {
	UpdateId          string
	Phase             FpgaUpdatePhase
	ProgressPercent   float64
	Message           string
	SavedContext      *FpgaTaskContext
	PreviousBitstreamId string
	NewBitstreamId    string
	RollbackAvailable bool
}

type FpgaHotUpdateResponse struct {
	Success      bool
	UpdateId     string
	Message      string
	SavedContext *FpgaTaskContext
}

type FpgaRollbackRequest struct {
	UpdateId      string
	NodeId        string
	DeviceAddress string
	SavedContext  *FpgaTaskContext
}

type FpgaRollbackResponse struct {
	Success         bool
	Message         string
	RestoredContext *FpgaTaskContext
}

type FpgaHotUpdateProgressRequest struct {
	UpdateId string
}

type FpgaBitstreamLoadRequest struct {
	NodeId        string
	DeviceAddress string
	BitstreamData []byte
}

type FpgaBitstreamLoadResponse struct {
	Success   bool
	Message   string
	PciStatus *PciStatus
}

type EnergyBudget struct {
	BudgetId         string
	Period           BudgetPeriod
	EnergyLimitKwh   float64
	CurrentUsageKwh  float64
	UsageRatio       float64
	PeriodStart      int64
	PeriodEnd        int64
	ThrottlingActive bool
}

type SetEnergyBudgetRequest struct {
	Period         BudgetPeriod
	EnergyLimitKwh float64
}

type SetEnergyBudgetResponse struct {
	Budget *EnergyBudget
}

type GetEnergyBudgetRequest struct {
	Period BudgetPeriod
}

type GetEnergyBudgetResponse struct {
	Budget *EnergyBudget
}
