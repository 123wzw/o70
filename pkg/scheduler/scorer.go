package scheduler

import (
	pb "github.com/heterocluster/hc-manager/proto"
)

const (
	weightDeviceMatch = 0.4
	weightUtilization = 0.35
	weightMemory      = 0.25
)

func ScoreNode(node *NodeDescriptor, affinities []ResolvedAffinity) float64 {
	matchScore := calcDeviceMatchScore(node, affinities)
	utilScore := calcUtilizationScore(node)
	memScore := calcMemoryScore(node)

	return weightDeviceMatch*matchScore +
		weightUtilization*utilScore +
		weightMemory*memScore
}

func calcDeviceMatchScore(node *NodeDescriptor, affinities []ResolvedAffinity) float64 {
	if len(affinities) == 0 {
		return 1.0
	}

	matched := 0
	for _, aff := range affinities {
		devices := node.FindDevices(aff.DeviceType)
		if len(devices) == 0 {
			if aff.Mandatory {
				return 0.0
			}
			continue
		}

		var totalCount uint32
		for _, d := range devices {
			totalCount += d.GetCount()
		}

		if totalCount >= aff.MinCount {
			matched++
		}
	}

	return float64(matched) / float64(len(affinities))
}

func calcUtilizationScore(node *NodeDescriptor) float64 {
	if node.DeviceUsage == nil || len(node.DeviceUsage) == 0 {
		return 1.0
	}

	var total float64
	for _, usage := range node.DeviceUsage {
		total += usage
	}
	avg := total / float64(len(node.DeviceUsage))

	return 1.0 - avg
}

func calcMemoryScore(node *NodeDescriptor) float64 {
	if node.Info == nil {
		return 0.0
	}
	total := node.Info.GetTotalMemoryBytes()
	if total == 0 {
		return 0.0
	}
	avail := node.AvailableMemory()
	return float64(avail) / float64(total)
}
