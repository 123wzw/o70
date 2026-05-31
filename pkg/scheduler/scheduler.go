package scheduler

import (
	"errors"
	"sort"

	pb "github.com/heterocluster/hc-manager/proto"
)

var ErrNoSuitableNode = errors.New("scheduler: no node satisfies all mandatory affinities")

type candidate struct {
	node  *NodeDescriptor
	score float64
}

func Schedule(spec *pb.JobSpec, nodes []*NodeDescriptor) (*ScheduleResult, error) {
	affinities, err := ParseAffinities(spec)
	if err != nil {
		return nil, err
	}

	rejected := make(map[string][]string)
	var candidates []candidate

	for _, node := range nodes {
		matched, reasons := MatchNode(node, affinities)
		if !matched {
			nodeID := resolveNodeID(node)
			rejected[nodeID] = reasons
			continue
		}

		score := ScoreNode(node, affinities)
		candidates = append(candidates, candidate{
			node:  node,
			score: score,
		})
	}

	if len(candidates) == 0 {
		return &ScheduleResult{
			JobID:         spec.GetJobId(),
			RejectedNodes: rejected,
		}, ErrNoSuitableNode
	}

	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].score != candidates[j].score {
			return candidates[i].score > candidates[j].score
		}
		pri := spec.GetPriority()
		ci := candidates[i].node.Info.GetCpuCores()
		cj := candidates[j].node.Info.GetCpuCores()
		if pri > 0 {
			return ci > cj
		}
		return ci < cj
	})

	best := candidates[0]
	return &ScheduleResult{
		JobID:         spec.GetJobId(),
		NodeID:        best.node.Info.GetNodeId(),
		NodeHostname:  best.node.Info.GetHostname(),
		Score:         best.score,
		RejectedNodes: rejected,
	}, nil
}

func resolveNodeID(node *NodeDescriptor) string {
	if node.Info != nil {
		return node.Info.GetNodeId()
	}
	return "unknown"
}
