package cmd

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"text/tabwriter"

	"github.com/heterocluster/hc-manager/proto"
	"github.com/spf13/cobra"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

var topoFormat string
var topoIncludeOffline bool

var clusterTopoCmd = &cobra.Command{
	Use:   "cluster-topo",
	Short: "扫描集群拓扑",
	Long:  "扫描异构集群拓扑，识别所有节点上的CPU/GPU/FPGA设备信息。",
	RunE:  runClusterTopo,
}

func init() {
	clusterTopoCmd.Flags().StringVar(&topoFormat, "format", "table", "输出格式 (json/table)")
	clusterTopoCmd.Flags().BoolVar(&topoIncludeOffline, "include-offline", false, "包含离线节点")

	rootCmd.AddCommand(clusterTopoCmd)
}

func runClusterTopo(cmd *cobra.Command, args []string) error {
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

	resp, err := client.GetTopology(ctx, &proto.TopologyRequest{
		IncludeOffline: topoIncludeOffline,
	})
	if err != nil {
		return fmt.Errorf("获取集群拓扑失败: %w", err)
	}

	switch strings.ToLower(topoFormat) {
	case "json":
		return printTopoJSON(resp)
	default:
		return printTopoTable(resp)
	}
}

func printTopoJSON(resp *proto.TopologyResponse) error {
	data, err := json.MarshalIndent(resp, "", "  ")
	if err != nil {
		return fmt.Errorf("JSON序列化失败: %w", err)
	}
	fmt.Println(string(data))
	return nil
}

func printTopoTable(resp *proto.TopologyResponse) error {
	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "NODE ID\tHOSTNAME\tIP\tSTATE\tCPU CORES\tMEMORY\tDEVICES")
	fmt.Fprintln(w, "-------\t--------\t--\t-----\t---------\t------\t-------")

	for _, node := range resp.Nodes {
		deviceSummary := formatDeviceSummary(node.Devices)
		memoryGB := float64(node.TotalMemoryBytes) / (1024 * 1024 * 1024)
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%d\t%.1fGB\t%s\n",
			node.NodeId, node.Hostname, node.IpAddress,
			nodeStateName(node.State), node.CpuCores, memoryGB,
			deviceSummary)
	}
	w.Flush()

	fmt.Printf("\n节点总数: %d\n", len(resp.Nodes))
	return nil
}

func formatDeviceSummary(devices []*proto.DeviceInfo) string {
	var parts []string
	for _, d := range devices {
		memGB := float64(d.MemoryBytes) / (1024 * 1024 * 1024)
		parts = append(parts, fmt.Sprintf("%s:%dx(%.0fGB)", deviceTypeName(d.Type), d.Count, memGB))
	}
	return strings.Join(parts, ", ")
}

func deviceTypeName(dt proto.DeviceType) string {
	switch dt {
	case proto.DeviceType_DEVICE_TYPE_CPU:
		return "CPU"
	case proto.DeviceType_DEVICE_TYPE_GPU:
		return "GPU"
	case proto.DeviceType_DEVICE_TYPE_FPGA:
		return "FPGA"
	default:
		return "UNKNOWN"
	}
}

func nodeStateName(ns proto.NodeState) string {
	switch ns {
	case proto.NodeState_NODE_STATE_ONLINE:
		return "ONLINE"
	case proto.NodeState_NODE_STATE_OFFLINE:
		return "OFFLINE"
	case proto.NodeState_NODE_STATE_DRAINING:
		return "DRAINING"
	case proto.NodeState_NODE_STATE_ERROR:
		return "ERROR"
	default:
		return "UNKNOWN"
	}
}
