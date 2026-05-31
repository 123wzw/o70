package cmd

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/heterocluster/hc-manager/proto"
	"github.com/spf13/cobra"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

var (
	monitorJobID  string
	monitorStream bool
)

var jobMonitorCmd = &cobra.Command{
	Use:   "job-monitor",
	Short: "实时监控任务状态",
	Long:  "实时监控异构调度任务的状态、资源占用和能耗数据。使用 --stream 开启持续监控模式。",
	RunE:  runJobMonitor,
}

func init() {
	jobMonitorCmd.Flags().StringVar(&monitorJobID, "job-id", "", "任务ID（必填）")
	jobMonitorCmd.Flags().BoolVar(&monitorStream, "stream", false, "持续监控模式")

	jobMonitorCmd.MarkFlagRequired("job-id")

	rootCmd.AddCommand(jobMonitorCmd)
}

func runJobMonitor(cmd *cobra.Command, args []string) error {
	addr := getServerAddr()
	t := getTimeout()

	conn, err := grpc.Dial(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return fmt.Errorf("连接gRPC服务器失败: %w", err)
	}
	defer conn.Close()

	client := proto.NewClusterServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), t)
	defer cancel()

	if monitorStream {
		return streamMonitor(ctx, client)
	}
	return singleMonitor(ctx, client)
}

func singleMonitor(ctx context.Context, client proto.ClusterServiceClient) error {
	resp, err := client.MonitorJob(ctx, &proto.MonitorRequest{
		JobId:  monitorJobID,
		Stream: false,
	})
	if err != nil {
		return fmt.Errorf("监控任务失败: %w", err)
	}

	printMonitorFrame(resp)
	return nil
}

func streamMonitor(ctx context.Context, client proto.ClusterServiceClient) error {
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	streamCtx, streamCancel := context.WithCancel(context.Background())
	defer streamCancel()

	go func() {
		<-sigCh
		fmt.Println("\n收到中断信号，停止监控...")
		streamCancel()
	}()

	stream, err := client.MonitorJob(streamCtx, &proto.MonitorRequest{
		JobId:  monitorJobID,
		Stream: true,
	})
	if err != nil {
		return fmt.Errorf("建立监控流失败: %w", err)
	}

	for {
		resp, err := stream.Recv()
		if err == io.EOF {
			fmt.Println("监控流已结束")
			return nil
		}
		if err != nil {
			return fmt.Errorf("接收监控数据失败: %w", err)
		}

		printMonitorFrame(resp)

		if isTerminalState(resp.Status) {
			fmt.Printf("\n任务已结束，状态: %s\n", jobStateName(resp.Status.GetState()))
			return nil
		}
	}
}

func printMonitorFrame(resp *proto.MonitorResponse) {
	ts := time.Unix(resp.Timestamp, 0).Format("15:04:05")
	status := resp.Status

	fmt.Printf("[%s] Job: %s | 状态: %s | 节点: %s | "+
		"CPU: %.1f%% | GPU: %.1f%% | GPU显存: %.1f%% | "+
		"功耗: %.1fW | 能耗: %.1fJ",
		ts, status.GetJobId(), jobStateName(status.GetState()), status.GetAssignedNodeId(),
		resp.CpuUsage, resp.GpuUsage, resp.GpuMemoryUsage,
		resp.PowerWatts, resp.EnergyJoules)

	if cf := resp.GetCarbonFootprint(); cf != nil {
		color := carbonLevelColor(cf.GetLevel())
		level := carbonLevelName(cf.GetLevel())
		carbonStr := formatCarbonGrams(cf.GetCarbonGrams())
		fmt.Printf(" | 碳足迹: %s%s (%s)%s", color, carbonStr, level, colorReset)
	}

	fmt.Println()
}

func isTerminalState(status *proto.JobStatus) bool {
	if status == nil {
		return false
	}
	switch status.State {
	case proto.JobState_JOB_STATE_COMPLETED,
		proto.JobState_JOB_STATE_FAILED,
		proto.JobState_JOB_STATE_CANCELLED:
		return true
	}
	return false
}

func jobStateName(js proto.JobState) string {
	switch js {
	case proto.JobState_JOB_STATE_PENDING:
		return "PENDING"
	case proto.JobState_JOB_STATE_RUNNING:
		return "RUNNING"
	case proto.JobState_JOB_STATE_COMPLETED:
		return "COMPLETED"
	case proto.JobState_JOB_STATE_FAILED:
		return "FAILED"
	case proto.JobState_JOB_STATE_CANCELLED:
		return "CANCELLED"
	default:
		return "UNKNOWN"
	}
}
