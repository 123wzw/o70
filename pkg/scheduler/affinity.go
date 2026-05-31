package scheduler

import (
	"fmt"
	"regexp"

	pb "github.com/heterocluster/hc-manager/proto"
)

func ParseAffinities(spec *pb.JobSpec) ([]ResolvedAffinity, error) {
	raw := spec.GetAffinities()
	if len(raw) == 0 {
		return nil, ErrNoAffinities
	}

	hasMandatory := false
	seen := make(map[pb.DeviceType]bool)
	result := make([]ResolvedAffinity, 0, len(raw))

	for _, a := range raw {
		dt := a.GetDeviceType()
		if dt == pb.DeviceType_DEVICE_TYPE_UNSPECIFIED {
			return nil, fmt.Errorf("scheduler: affinity with unspecified device type is invalid")
		}

		if a.GetMandatory() {
			if seen[dt] {
				return nil, ErrDuplicateMandatory
			}
			seen[dt] = true
			hasMandatory = true
		}

		var re *regexp.Regexp
		pattern := a.GetModelPattern()
		if pattern != "" {
			compiled, err := regexp.Compile(pattern)
			if err != nil {
				return nil, fmt.Errorf("%w: %q: %v", ErrInvalidModelPattern, pattern, err)
			}
			re = compiled
		}

		result = append(result, ResolvedAffinity{
			DeviceType:   dt,
			MinCount:     a.GetMinCount(),
			MinMemory:    a.GetMinMemoryBytes(),
			ModelPattern: pattern,
			ModelRegex:   re,
			Mandatory:    a.GetMandatory(),
		})
	}

	if !hasMandatory {
		return nil, ErrNoMandatoryDevice
	}

	return result, nil
}

func MatchNode(node *NodeDescriptor, affinities []ResolvedAffinity) (bool, []string) {
	var reasons []string

	for _, aff := range affinities {
		if !aff.Mandatory {
			continue
		}

		if !matchDeviceOnNode(node, aff) {
			reasons = append(reasons, formatRejectionReason(node, aff))
		}
	}

	if len(reasons) > 0 {
		return false, reasons
	}
	return true, nil
}

func matchDeviceOnNode(node *NodeDescriptor, aff ResolvedAffinity) bool {
	devices := node.FindDevices(aff.DeviceType)
	if len(devices) == 0 {
		return false
	}

	var totalCount uint32
	for _, d := range devices {
		totalCount += d.GetCount()
	}
	if totalCount < aff.MinCount {
		return false
	}

	for _, d := range devices {
		if aff.MinMemory > 0 && d.GetMemoryBytes() < aff.MinMemory {
			continue
		}
		if aff.ModelRegex != nil && !aff.ModelRegex.MatchString(d.GetModel()) {
			continue
		}
		return true
	}

	return false
}

func formatRejectionReason(node *NodeDescriptor, aff ResolvedAffinity) string {
	hostname := "unknown"
	if node.Info != nil {
		hostname = node.Info.GetHostname()
	}
	return fmt.Sprintf(
		"node %s lacks mandatory device %s (min_count=%d, min_memory=%d, model_pattern=%q)",
		hostname,
		aff.DeviceType,
		aff.MinCount,
		aff.MinMemory,
		aff.ModelPattern,
	)
}
