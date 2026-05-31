package scheduler

import (
	"errors"
	"regexp"

	pb "github.com/heterocluster/hc-manager/proto"
)

var (
	ErrNoAffinities       = errors.New("scheduler: job spec must contain at least one affinity")
	ErrDuplicateMandatory = errors.New("scheduler: duplicate mandatory device type in affinities")
	ErrInvalidModelPattern = errors.New("scheduler: invalid model pattern regex")
	ErrNoMandatoryDevice  = errors.New("scheduler: at least one mandatory affinity is required")
)

type NodeDescriptor struct {
	Info        *pb.NodeInfo
	UsedMemory  uint64
	UsedCPU     uint32
	DeviceUsage map[pb.DeviceType]float64
}

func (n *NodeDescriptor) AvailableMemory() uint64 {
	if n.Info == nil {
		return 0
	}
	total := n.Info.GetTotalMemoryBytes()
	if n.UsedMemory >= total {
		return 0
	}
	return total - n.UsedMemory
}

func (n *NodeDescriptor) AvailableCPU() uint32 {
	if n.Info == nil {
		return 0
	}
	total := n.Info.GetCpuCores()
	if n.UsedCPU >= total {
		return 0
	}
	return total - n.UsedCPU
}

func (n *NodeDescriptor) FindDevices(devType pb.DeviceType) []*pb.DeviceInfo {
	if n.Info == nil {
		return nil
	}
	var result []*pb.DeviceInfo
	for _, d := range n.Info.GetDevices() {
		if d.GetType() == devType {
			result = append(result, d)
		}
	}
	return result
}

type ResolvedAffinity struct {
	DeviceType   pb.DeviceType
	MinCount     uint32
	MinMemory    uint64
	ModelPattern string
	ModelRegex   *regexp.Regexp
	Mandatory    bool
}

type ScheduleResult struct {
	JobID         string
	NodeID        string
	NodeHostname  string
	Score         float64
	RejectedNodes map[string][]string
}
