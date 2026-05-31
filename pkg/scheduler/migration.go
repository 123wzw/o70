package scheduler

import (
	"errors"
	"fmt"
	"sort"
	"strconv"

	pb "github.com/heterocluster/hc-manager/proto"
)

type MigrationStepType int

const (
	MigrationStepCheckpoint MigrationStepType = iota
	MigrationStepTransfer
	MigrationStepRestore
)

type MigrationStepStatus int

const (
	MigrationStepPending MigrationStepStatus = iota
	MigrationStepInProgress
	MigrationStepDone
	MigrationStepFailed
)

type MigrationStep struct {
	Type        MigrationStepType
	Description string
	Status      MigrationStepStatus
}

type MigrationPlan struct {
	JobID      string
	SourceNode string
	TargetNode string
	Steps      []MigrationStep
}

type NodePowerProfile struct {
	NodeID               string
	AvgPowerW            float64
	TDP                  float64
	PowerEfficiencyScore float64
}

type MigrationPlanner struct{}

var (
	ErrNoCandidateNodes = errors.New("scheduler: no candidate nodes available for migration")
	ErrNoAffinityMatch  = errors.New("scheduler: no candidate node satisfies device affinity requirements")
	ErrNoJobsToMigrate  = errors.New("scheduler: no jobs to migrate")
	ErrEmptyPlan        = errors.New("scheduler: cannot execute empty migration plan")
)

func NewMigrationPlanner() *MigrationPlanner {
	return &MigrationPlanner{}
}

func (p *MigrationPlanner) PlanMigration(jobs []*pb.JobSpec, sourceNode *NodeDescriptor, candidateNodes []*NodeDescriptor) (*MigrationPlan, error) {
	if len(jobs) == 0 {
		return nil, ErrNoJobsToMigrate
	}
	if len(candidateNodes) == 0 {
		return nil, ErrNoCandidateNodes
	}

	profiles := ScoreByPowerEfficiency(candidateNodes)
	sourceID := resolveNodeID(sourceNode)

	for _, profile := range profiles {
		var targetNode *NodeDescriptor
		for _, n := range candidateNodes {
			if resolveNodeID(n) == profile.NodeID {
				targetNode = n
				break
			}
		}
		if targetNode == nil {
			continue
		}

		if !allJobsMatchNode(jobs, targetNode) {
			continue
		}

		targetID := resolveNodeID(targetNode)
		return &MigrationPlan{
			JobID:      jobs[0].GetJobId(),
			SourceNode: sourceID,
			TargetNode: targetID,
			Steps:      buildMigrationSteps(jobs, sourceID, targetID),
		}, nil
	}

	return nil, ErrNoAffinityMatch
}

func allJobsMatchNode(jobs []*pb.JobSpec, node *NodeDescriptor) bool {
	for _, job := range jobs {
		affinities, err := ParseAffinities(job)
		if err != nil {
			return false
		}
		matched, _ := MatchNode(node, affinities)
		if !matched {
			return false
		}
	}
	return true
}

func buildMigrationSteps(jobs []*pb.JobSpec, sourceID, targetID string) []MigrationStep {
	return []MigrationStep{
		{
			Type:        MigrationStepCheckpoint,
			Description: fmt.Sprintf("checkpoint %d job(s) on %s", len(jobs), sourceID),
			Status:      MigrationStepPending,
		},
		{
			Type:        MigrationStepTransfer,
			Description: fmt.Sprintf("transfer %d job(s) from %s to %s", len(jobs), sourceID, targetID),
			Status:      MigrationStepPending,
		},
		{
			Type:        MigrationStepRestore,
			Description: fmt.Sprintf("restore %d job(s) on %s", len(jobs), targetID),
			Status:      MigrationStepPending,
		},
	}
}

func (p *MigrationPlanner) ExecuteMigration(plan *MigrationPlan) error {
	if plan == nil || len(plan.Steps) == 0 {
		return ErrEmptyPlan
	}

	for i := range plan.Steps {
		plan.Steps[i].Status = MigrationStepInProgress
		if err := p.executeStep(&plan.Steps[i], plan); err != nil {
			plan.Steps[i].Status = MigrationStepFailed
			return fmt.Errorf("scheduler: migration step %d (%s) failed: %w", i, plan.Steps[i].Description, err)
		}
		plan.Steps[i].Status = MigrationStepDone
	}

	return nil
}

func (p *MigrationPlanner) executeStep(step *MigrationStep, plan *MigrationPlan) error {
	switch step.Type {
	case MigrationStepCheckpoint:
		return p.checkpoint(plan)
	case MigrationStepTransfer:
		return p.transfer(plan)
	case MigrationStepRestore:
		return p.restore(plan)
	default:
		return fmt.Errorf("scheduler: unknown migration step type: %d", step.Type)
	}
}

func (p *MigrationPlanner) checkpoint(plan *MigrationPlan) error {
	return nil
}

func (p *MigrationPlanner) transfer(plan *MigrationPlan) error {
	return nil
}

func (p *MigrationPlanner) restore(plan *MigrationPlan) error {
	return nil
}

func ScoreByPowerEfficiency(nodes []*NodeDescriptor) []*NodePowerProfile {
	profiles := make([]*NodePowerProfile, 0, len(nodes))
	for _, node := range nodes {
		profiles = append(profiles, computePowerProfile(node))
	}

	sort.Slice(profiles, func(i, j int) bool {
		return profiles[i].PowerEfficiencyScore > profiles[j].PowerEfficiencyScore
	})

	return profiles
}

func computePowerProfile(node *NodeDescriptor) *NodePowerProfile {
	nodeID := resolveNodeID(node)
	labels := node.Info.GetLabels()

	avgPower := parseFloatLabel(labels, "avg_power_watts")
	tdp := parseFloatLabel(labels, "tdp_watts")
	flopsPerWatt := parseFloatLabel(labels, "flops_per_watt")

	var tdpRatio float64
	if avgPower > 0 && tdp > 0 {
		tdpRatio = tdp / avgPower
	}

	score := flopsPerWatt*0.6 + tdpRatio*100*0.4

	return &NodePowerProfile{
		NodeID:               nodeID,
		AvgPowerW:            avgPower,
		TDP:                  tdp,
		PowerEfficiencyScore: score,
	}
}

func parseFloatLabel(labels map[string]string, key string) float64 {
	val, ok := labels[key]
	if !ok {
		return 0
	}
	f, err := strconv.ParseFloat(val, 64)
	if err != nil {
		return 0
	}
	return f
}
