package proto

import (
	"context"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type ClusterServiceServer interface {
	GetTopology(context.Context, *TopologyRequest) (*TopologyResponse, error)
	SubmitJob(context.Context, *SubmitRequest) (*SubmitResponse, error)
	MonitorJob(*MonitorRequest, ClusterService_MonitorJobServer) error
	DiagnoseNode(context.Context, *DiagnoseRequest) (*DiagnoseResult, error)
	QueryEnergy(context.Context, *EnergyQuery) (*EnergyData, error)
	LoadFpgaBitstream(context.Context, *FpgaBitstreamLoadRequest) (*FpgaBitstreamLoadResponse, error)
	SetEnergyBudget(context.Context, *SetEnergyBudgetRequest) (*SetEnergyBudgetResponse, error)
	GetEnergyBudget(context.Context, *GetEnergyBudgetRequest) (*GetEnergyBudgetResponse, error)
	QueryCarbonFootprint(context.Context, *QueryCarbonFootprintRequest) (*QueryCarbonFootprintResponse, error)
	FpgaHotUpdate(*FpgaHotUpdateRequest, ClusterService_FpgaHotUpdateServer) error
	FpgaRollback(context.Context, *FpgaRollbackRequest) (*FpgaRollbackResponse, error)
	mustEmbedUnimplementedClusterServiceServer()
}

type UnimplementedClusterServiceServer struct{}

func (UnimplementedClusterServiceServer) GetTopology(context.Context, *TopologyRequest) (*TopologyResponse, error) {
	return nil, status.Errorf(codes.Unimplemented, "method GetTopology not implemented")
}

func (UnimplementedClusterServiceServer) SubmitJob(context.Context, *SubmitRequest) (*SubmitResponse, error) {
	return nil, status.Errorf(codes.Unimplemented, "method SubmitJob not implemented")
}

func (UnimplementedClusterServiceServer) MonitorJob(*MonitorRequest, ClusterService_MonitorJobServer) error {
	return status.Errorf(codes.Unimplemented, "method MonitorJob not implemented")
}

func (UnimplementedClusterServiceServer) DiagnoseNode(context.Context, *DiagnoseRequest) (*DiagnoseResult, error) {
	return nil, status.Errorf(codes.Unimplemented, "method DiagnoseNode not implemented")
}

func (UnimplementedClusterServiceServer) QueryEnergy(context.Context, *EnergyQuery) (*EnergyData, error) {
	return nil, status.Errorf(codes.Unimplemented, "method QueryEnergy not implemented")
}

func (UnimplementedClusterServiceServer) LoadFpgaBitstream(context.Context, *FpgaBitstreamLoadRequest) (*FpgaBitstreamLoadResponse, error) {
	return nil, status.Errorf(codes.Unimplemented, "method LoadFpgaBitstream not implemented")
}

func (UnimplementedClusterServiceServer) SetEnergyBudget(context.Context, *SetEnergyBudgetRequest) (*SetEnergyBudgetResponse, error) {
	return nil, status.Errorf(codes.Unimplemented, "method SetEnergyBudget not implemented")
}

func (UnimplementedClusterServiceServer) GetEnergyBudget(context.Context, *GetEnergyBudgetRequest) (*GetEnergyBudgetResponse, error) {
	return nil, status.Errorf(codes.Unimplemented, "method GetEnergyBudget not implemented")
}

func (UnimplementedClusterServiceServer) QueryCarbonFootprint(context.Context, *QueryCarbonFootprintRequest) (*QueryCarbonFootprintResponse, error) {
	return nil, status.Errorf(codes.Unimplemented, "method QueryCarbonFootprint not implemented")
}

func (UnimplementedClusterServiceServer) FpgaHotUpdate(*FpgaHotUpdateRequest, ClusterService_FpgaHotUpdateServer) error {
	return status.Errorf(codes.Unimplemented, "method FpgaHotUpdate not implemented")
}

func (UnimplementedClusterServiceServer) FpgaRollback(context.Context, *FpgaRollbackRequest) (*FpgaRollbackResponse, error) {
	return nil, status.Errorf(codes.Unimplemented, "method FpgaRollback not implemented")
}

func (UnimplementedClusterServiceServer) mustEmbedUnimplementedClusterServiceServer() {}

type ClusterService_MonitorJobServer interface {
	Send(*MonitorResponse) error
	grpc.ServerStream
}

type ClusterService_FpgaHotUpdateServer interface {
	Send(*FpgaHotUpdateProgress) error
	grpc.ServerStream
}

func RegisterClusterServiceServer(s *grpc.Server, srv ClusterServiceServer) {
	s.RegisterService(&_ClusterService_serviceDesc, srv)
}

var _ClusterService_serviceDesc = grpc.ServiceDesc{
	ServiceName: "cluster.ClusterService",
	HandlerType: (*ClusterServiceServer)(nil),
	Methods: []grpc.MethodDesc{
		{MethodName: "GetTopology", Handler: nil},
		{MethodName: "SubmitJob", Handler: nil},
		{MethodName: "DiagnoseNode", Handler: nil},
		{MethodName: "QueryEnergy", Handler: nil},
		{MethodName: "LoadFpgaBitstream", Handler: nil},
		{MethodName: "SetEnergyBudget", Handler: nil},
		{MethodName: "GetEnergyBudget", Handler: nil},
		{MethodName: "QueryCarbonFootprint", Handler: nil},
		{MethodName: "FpgaRollback", Handler: nil},
	},
	Streams: []grpc.StreamDesc{
		{StreamName: "MonitorJob", Handler: nil, ServerStreams: true},
		{StreamName: "FpgaHotUpdate", Handler: nil, ServerStreams: true},
	},
	Metadata: "cluster.proto",
}
