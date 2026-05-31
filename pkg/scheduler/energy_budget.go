package scheduler

import (
	"errors"
	"fmt"

	pb "github.com/heterocluster/hc-manager/proto"
)

const urgentPriorityThreshold uint32 = 5

type ThrottleLevel int

const (
	ThrottleNone      ThrottleLevel = iota
	ThrottleWarning
	ThrottleCritical
	ThrottleEmergency
)

type ThrottleAction struct {
	Level             ThrottleLevel
	DeprioritizedJobs []*pb.JobSpec
	MigrateJobs       []*pb.JobSpec
}

type BudgetStore interface {
	GetCurrentEnergyUsage(period string) (float64, error)
}

type EnergyBudgetManager struct {
	store         BudgetStore
	dailyLimit    float64
	monthlyLimit  float64
	dailyUsage    float64
	monthlyUsage  float64
}

func NewEnergyBudgetManager(store BudgetStore) *EnergyBudgetManager {
	return &EnergyBudgetManager{
		store: store,
	}
}

func (m *EnergyBudgetManager) SetBudget(period pb.BudgetPeriod, limitKWh float64) error {
	if limitKWh <= 0 {
		return errors.New("scheduler: energy budget limit must be positive")
	}
	switch period {
	case pb.BudgetPeriod_BUDGET_PERIOD_DAILY:
		m.dailyLimit = limitKWh
	case pb.BudgetPeriod_BUDGET_PERIOD_MONTHLY:
		m.monthlyLimit = limitKWh
	default:
		return fmt.Errorf("scheduler: unsupported budget period: %v", period)
	}
	return nil
}

func (m *EnergyBudgetManager) GetBudget(period pb.BudgetPeriod) (*pb.EnergyBudget, error) {
	var limit, usage float64
	switch period {
	case pb.BudgetPeriod_BUDGET_PERIOD_DAILY:
		limit = m.dailyLimit
		usage = m.dailyUsage
	case pb.BudgetPeriod_BUDGET_PERIOD_MONTHLY:
		limit = m.monthlyLimit
		usage = m.monthlyUsage
	default:
		return nil, fmt.Errorf("scheduler: unsupported budget period: %v", period)
	}

	if limit <= 0 {
		return nil, errors.New("scheduler: budget not set for the specified period")
	}

	usageRatio := usage / limit
	return &pb.EnergyBudget{
		Period:           period,
		EnergyLimitKwh:  limit,
		CurrentUsageKwh: usage,
		UsageRatio:      usageRatio,
		ThrottlingActive: usageRatio >= 0.7,
	}, nil
}

func (m *EnergyBudgetManager) CheckThrottle() (bool, ThrottleAction, error) {
	m.refreshUsage()

	budget, err := m.GetBudget(pb.BudgetPeriod_BUDGET_PERIOD_MONTHLY)
	if err == nil {
		throttled, level := m.ShouldThrottle(budget.GetCurrentUsageKwh(), budget.GetEnergyLimitKwh())
		if throttled {
			return true, ThrottleAction{Level: level}, nil
		}
	}

	budget, err = m.GetBudget(pb.BudgetPeriod_BUDGET_PERIOD_DAILY)
	if err == nil {
		throttled, level := m.ShouldThrottle(budget.GetCurrentUsageKwh(), budget.GetEnergyLimitKwh())
		if throttled {
			return true, ThrottleAction{Level: level}, nil
		}
	}

	return false, ThrottleAction{Level: ThrottleNone}, nil
}

func (m *EnergyBudgetManager) refreshUsage() {
	if daily, err := m.store.GetCurrentEnergyUsage("daily"); err == nil {
		m.dailyUsage = daily
	}
	if monthly, err := m.store.GetCurrentEnergyUsage("monthly"); err == nil {
		m.monthlyUsage = monthly
	}
}

func (m *EnergyBudgetManager) AdjustPriorities(jobs []*pb.JobSpec) []*pb.JobSpec {
	m.refreshUsage()

	usageRatio := m.effectiveUsageRatio()
	result := make([]*pb.JobSpec, len(jobs))
	copy(result, jobs)

	for i, job := range result {
		if isUrgent(job) {
			continue
		}

		switch {
		case usageRatio >= 0.95:
			job.SchedulerHint = "suspend;trigger-migration"
		case usageRatio >= 0.85:
			newPri := uint32(0)
			if job.GetPriority() > 2 {
				newPri = job.GetPriority() - 2
			}
			job.Priority = newPri
			job.SchedulerHint = "migratable"
		case usageRatio >= 0.70:
			newPri := uint32(0)
			if job.GetPriority() > 1 {
				newPri = job.GetPriority() - 1
			}
			job.Priority = newPri
		}
		result[i] = job
	}

	return result
}

func (m *EnergyBudgetManager) effectiveUsageRatio() float64 {
	ratio := 0.0
	if m.monthlyLimit > 0 {
		ratio = m.monthlyUsage / m.monthlyLimit
	}
	if m.dailyLimit > 0 {
		dailyRatio := m.dailyUsage / m.dailyLimit
		if dailyRatio > ratio {
			ratio = dailyRatio
		}
	}
	return ratio
}

func (m *EnergyBudgetManager) ShouldThrottle(currentUsage, limitKWh float64) (bool, ThrottleLevel) {
	if limitKWh <= 0 {
		return false, ThrottleNone
	}
	ratio := currentUsage / limitKWh
	switch {
	case ratio >= 0.95:
		return true, ThrottleEmergency
	case ratio >= 0.85:
		return true, ThrottleCritical
	case ratio >= 0.70:
		return true, ThrottleWarning
	default:
		return false, ThrottleNone
	}
}

func isUrgent(job *pb.JobSpec) bool {
	return job.GetPriority() >= urgentPriorityThreshold
}
