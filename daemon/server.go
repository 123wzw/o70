package daemon

import (
	"context"
	"time"

	pb "github.com/heterocluster/hc-manager/proto"
	"github.com/heterocluster/hc-manager/pkg/carbon"
	"github.com/heterocluster/hc-manager/pkg/collector"
	"github.com/heterocluster/hc-manager/pkg/scheduler"
	"github.com/heterocluster/hc-manager/pkg/storage"
)

var (
	timeNow        = func() time.Time { return time.Now() }
	timeAfterMillis = func(ms int64) <-chan time.Time { return time.After(time.Duration(ms) * time.Millisecond) }
)

type ClusterServer struct {
	pb.UnimplementedClusterServiceServer
	store        *storage.EtcdStore
	fpgaMgr      *FpgaManager
	collector    *collector.Collector
	hotUpdateMgr *FpgaHotUpdateManager
	budgetMgr    *scheduler.EnergyBudgetManager
	carbon       *carbon.CarbonTracker
}

func NewClusterServer(
	store *storage.EtcdStore,
	fpgaMgr *FpgaManager,
	coll *collector.Collector,
	hotUpdateMgr *FpgaHotUpdateManager,
	budgetMgr *scheduler.EnergyBudgetManager,
	carbonTracker *carbon.CarbonTracker,
) *ClusterServer {
	return &ClusterServer{
		store:        store,
		fpgaMgr:      fpgaMgr,
		collector:    coll,
		hotUpdateMgr: hotUpdateMgr,
		budgetMgr:    budgetMgr,
		carbon:       carbonTracker,
	}
}

func (s *ClusterServer) GetTopology(ctx context.Context, req *pb.TopologyRequest) (*pb.TopologyResponse, error) {
	nodes, err := s.store.ListNodes(ctx, req.IncludeOffline)
	if err != nil {
		return nil, err
	}
	return &pb.TopologyResponse{
		Nodes:     nodes,
		Timestamp: currentTimeMillis(),
	}, nil
}

func (s *ClusterServer) SubmitJob(ctx context.Context, req *pb.SubmitRequest) (*pb.SubmitResponse, error) {
	if req.Spec == nil {
		return &pb.SubmitResponse{Accepted: false, Message: "missing job spec"}, nil
	}

	if s.budgetMgr != nil {
		jobs := []*pb.JobSpec{req.Spec}
		adjusted := s.budgetMgr.AdjustPriorities(jobs)
		req.Spec = adjusted[0]
	}

	jobID, err := s.store.CreateJob(ctx, req.Spec)
	if err != nil {
		return &pb.SubmitResponse{Accepted: false, Message: err.Error()}, nil
	}
	return &pb.SubmitResponse{JobId: jobID, Accepted: true}, nil
}

func (s *ClusterServer) MonitorJob(req *pb.MonitorRequest, stream pb.ClusterService_MonitorJobServer) error {
	ctx := stream.Context()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		status, err := s.store.GetJobStatus(ctx, req.JobId)
		if err != nil {
			return err
		}

		metrics := s.collector.LatestMetrics(req.JobId)
		resp := &pb.MonitorResponse{
			Status:    status,
			Timestamp: currentTimeMillis(),
		}
		if metrics != nil {
			resp.CpuUsage = metrics.CpuUsage
			resp.GpuUsage = metrics.GpuUsage
			resp.GpuMemoryUsage = metrics.GpuMemoryUsage
			resp.PowerWatts = metrics.PowerWatts
			resp.EnergyJoules = metrics.EnergyJoules

			if s.carbon != nil {
				energyKWh := metrics.EnergyJoules / 3600000.0
				region := "CN"
				footprint, err := s.carbon.CalculateFootprint(
					req.JobId,
					status.GetAssignedNodeId(),
					energyKWh,
					region,
				)
				if err == nil && footprint != nil {
					factor := &pb.CarbonIntensityFactor{
						Region:         footprint.Region,
						GramsCo2PerKwh: footprint.IntensityFactor.GramsCO2PerKWh,
						Source:         footprint.IntensityFactor.Source,
						UpdatedAt:      footprint.IntensityFactor.UpdatedAt.Unix(),
					}
					resp.CarbonFootprint = &pb.CarbonFootprint{
						JobId:          footprint.JobID,
						NodeId:         footprint.NodeID,
						EnergyKwh:      footprint.EnergyKWh,
						CarbonGrams:    footprint.CarbonGrams,
						Level:          footprint.Level,
						Region:         footprint.Region,
						IntensityFactor: factor,
						Timestamp:      footprint.Timestamp.Unix(),
					}
				}
			}
		}

		if err := stream.Send(resp); err != nil {
			return err
		}

		if !req.Stream || isTerminalState(status.GetState()) {
			return nil
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timeAfterMillis(1000):
		}
	}
}

func (s *ClusterServer) DiagnoseNode(ctx context.Context, req *pb.DiagnoseRequest) (*pb.DiagnoseResult, error) {
	result, err := s.store.DiagnoseNode(ctx, req.NodeId, req.DeviceTypes, req.DeepCheck)
	if err != nil {
		return nil, err
	}
	result.Timestamp = currentTimeMillis()
	return result, nil
}

func (s *ClusterServer) QueryEnergy(ctx context.Context, req *pb.EnergyQuery) (*pb.EnergyData, error) {
	return s.store.QueryEnergy(ctx, req)
}

func (s *ClusterServer) LoadFpgaBitstream(ctx context.Context, req *pb.FpgaBitstreamLoadRequest) (*pb.FpgaBitstreamLoadResponse, error) {
	if req.DeviceAddress == "" {
		return &pb.FpgaBitstreamLoadResponse{
			Success: false,
			Message: "device_address is required",
		}, nil
	}
	if len(req.BitstreamData) == 0 {
		return &pb.FpgaBitstreamLoadResponse{
			Success: false,
			Message: "bitstream_data is empty",
		}, nil
	}

	err := s.fpgaMgr.LoadBitstream(req.DeviceAddress, req.BitstreamData)
	if err != nil {
		pciStatus := s.fpgaMgr.CurrentPciStatus(req.DeviceAddress)
		return &pb.FpgaBitstreamLoadResponse{
			Success:   false,
			Message:   err.Error(),
			PciStatus: pciStatus,
		}, nil
	}

	pciStatus := s.fpgaMgr.CurrentPciStatus(req.DeviceAddress)
	return &pb.FpgaBitstreamLoadResponse{
		Success:   true,
		Message:   "bitstream loaded successfully",
		PciStatus: pciStatus,
	}, nil
}

func (s *ClusterServer) SetEnergyBudget(ctx context.Context, req *pb.SetEnergyBudgetRequest) (*pb.SetEnergyBudgetResponse, error) {
	if s.budgetMgr == nil {
		return nil, nil
	}
	if err := s.budgetMgr.SetBudget(req.Period, req.EnergyLimitKwh); err != nil {
		return nil, err
	}
	budget, err := s.budgetMgr.GetBudget(req.Period)
	if err != nil {
		return nil, err
	}
	return &pb.SetEnergyBudgetResponse{Budget: budget}, nil
}

func (s *ClusterServer) GetEnergyBudget(ctx context.Context, req *pb.GetEnergyBudgetRequest) (*pb.GetEnergyBudgetResponse, error) {
	if s.budgetMgr == nil {
		return nil, nil
	}
	budget, err := s.budgetMgr.GetBudget(req.Period)
	if err != nil {
		return nil, err
	}
	return &pb.GetEnergyBudgetResponse{Budget: budget}, nil
}

func (s *ClusterServer) QueryCarbonFootprint(ctx context.Context, req *pb.QueryCarbonFootprintRequest) (*pb.QueryCarbonFootprintResponse, error) {
	if s.carbon == nil {
		return &pb.QueryCarbonFootprintResponse{}, nil
	}

	filter := carbon.FootprintFilter{
		JobID:  req.JobId,
		NodeID: req.NodeId,
	}
	if req.StartTime > 0 {
		filter.StartTime = time.Unix(req.StartTime, 0)
	}
	if req.EndTime > 0 {
		filter.EndTime = time.Unix(req.EndTime, 0)
	}

	summary, err := s.carbon.QueryFootprints(filter)
	if err != nil {
		return nil, err
	}

	footprints := make([]*pb.CarbonFootprint, 0, len(summary.Entries))
	for _, e := range summary.Entries {
		factor := &pb.CarbonIntensityFactor{}
		if e.IntensityFactor != nil {
			factor = &pb.CarbonIntensityFactor{
				Region:         e.Region,
				GramsCo2PerKwh: e.IntensityFactor.GramsCO2PerKWh,
				Source:         e.IntensityFactor.Source,
				UpdatedAt:      e.IntensityFactor.UpdatedAt.Unix(),
			}
		}
		footprints = append(footprints, &pb.CarbonFootprint{
			JobId:           e.JobID,
			NodeId:          e.NodeID,
			EnergyKwh:       e.EnergyKWh,
			CarbonGrams:     e.CarbonGrams,
			Level:           e.Level,
			Region:          e.Region,
			IntensityFactor: factor,
			Timestamp:       e.Timestamp.Unix(),
		})
	}

	return &pb.QueryCarbonFootprintResponse{
		Footprints:       footprints,
		TotalCarbonGrams: summary.TotalCarbonGrams,
		TotalEnergyKwh:   summary.TotalEnergyKWh,
	}, nil
}

func (s *ClusterServer) FpgaHotUpdate(req *pb.FpgaHotUpdateRequest, stream pb.ClusterService_FpgaHotUpdateServer) error {
	if s.hotUpdateMgr == nil {
		return nil
	}

	ch, _, err := s.hotUpdateMgr.StartUpdate(req)
	if err != nil {
		return err
	}

	for progress := range ch {
		if err := stream.Send(progress); err != nil {
			return err
		}
	}

	return nil
}

func (s *ClusterServer) FpgaRollback(ctx context.Context, req *pb.FpgaRollbackRequest) (*pb.FpgaRollbackResponse, error) {
	if s.hotUpdateMgr == nil {
		return &pb.FpgaRollbackResponse{
			Success: false,
			Message: "hot update manager not available",
		}, nil
	}

	return s.hotUpdateMgr.Rollback(req)
}

func isTerminalState(state pb.JobState) bool {
	return state == pb.JobState_JOB_STATE_COMPLETED ||
		state == pb.JobState_JOB_STATE_FAILED ||
		state == pb.JobState_JOB_STATE_CANCELLED
}

func currentTimeMillis() int64 {
	return timeNow().UnixMilli()
}
