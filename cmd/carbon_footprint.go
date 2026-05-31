package cmd

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/heterocluster/hc-manager/proto"
	"github.com/spf13/cobra"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

var (
	carbonJobID   string
	carbonNodeID  string
	carbonStart   string
	carbonEnd     string
	carbonFormat  string
)

var carbonFootprintCmd = &cobra.Command{
	Use:   "carbon-footprint",
	Short: "任务碳足迹查询",
	Long: `查询任务执行的CO2当量排放，基于节点所在区域的电网碳强度因子计算。

支持按任务ID、节点ID或时间范围查询。输出包含颜色标记的碳排放等级：
  绿色 - LOW    (< 100g)
  黄色 - MEDIUM (100g ~ 500g)
  橙色 - HIGH   (500g ~ 2000g)
  红色 - CRITICAL (> 2000g)

示例：
  hc carbon-footprint --job-id job-123
  hc carbon-footprint --node-id gpu-node-01 --start 2026-05-01 --end 2026-05-30`,
	RunE: runCarbonFootprint,
}

func init() {
	carbonFootprintCmd.Flags().StringVar(&carbonJobID, "job-id", "", "任务ID")
	carbonFootprintCmd.Flags().StringVar(&carbonNodeID, "node-id", "", "节点ID")
	carbonFootprintCmd.Flags().StringVar(&carbonStart, "start", "", "开始时间 (YYYY-MM-DD 或 RFC3339)")
	carbonFootprintCmd.Flags().StringVar(&carbonEnd, "end", "", "结束时间 (YYYY-MM-DD 或 RFC3339)")
	carbonFootprintCmd.Flags().StringVar(&carbonFormat, "format", "table", "输出格式 (table/json)")

	rootCmd.AddCommand(carbonFootprintCmd)
}

func parseCarbonTime(s string) (int64, error) {
	if s == "" {
		return 0, nil
	}

	if t, err := time.Parse("2006-01-02", s); err == nil {
		return t.Unix(), nil
	}

	if t, err := time.Parse(time.RFC3339, s); err == nil {
		return t.Unix(), nil
	}

	return 0, fmt.Errorf("无效的时间格式: %s (支持 YYYY-MM-DD 或 RFC3339)", s)
}

func carbonLevelColor(level proto.CarbonLevel) string {
	switch level {
	case proto.CarbonLevel_CARBON_LEVEL_LOW:
		return colorGreen
	case proto.CarbonLevel_CARBON_LEVEL_MEDIUM:
		return colorYellow
	case proto.CarbonLevel_CARBON_LEVEL_HIGH:
		return "\033[38;5;208m"
	case proto.CarbonLevel_CARBON_LEVEL_CRITICAL:
		return colorRed
	default:
		return ""
	}
}

func carbonLevelName(level proto.CarbonLevel) string {
	switch level {
	case proto.CarbonLevel_CARBON_LEVEL_LOW:
		return "LOW"
	case proto.CarbonLevel_CARBON_LEVEL_MEDIUM:
		return "MEDIUM"
	case proto.CarbonLevel_CARBON_LEVEL_HIGH:
		return "HIGH"
	case proto.CarbonLevel_CARBON_LEVEL_CRITICAL:
		return "CRITICAL"
	default:
		return "UNKNOWN"
	}
}

func formatCarbonGrams(grams float64) string {
	if grams >= 1000 {
		return fmt.Sprintf("%.2f kg", grams/1000)
	}
	return fmt.Sprintf("%.0f g", grams)
}

func runCarbonFootprint(cmd *cobra.Command, args []string) error {
	startTs, err := parseCarbonTime(carbonStart)
	if err != nil {
		return err
	}

	endTs, err := parseCarbonTime(carbonEnd)
	if err != nil {
		return err
	}

	addr := getServerAddr()
	conn, err := grpc.Dial(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return fmt.Errorf("连接gRPC服务器失败: %w", err)
	}
	defer conn.Close()

	client := proto.NewClusterServiceClient(conn)

	timeout := getTimeout()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	resp, err := client.QueryCarbonFootprint(ctx, &proto.QueryCarbonFootprintRequest{
		JobId:     carbonJobID,
		NodeId:    carbonNodeID,
		StartTime: startTs,
		EndTime:   endTs,
	})
	if err != nil {
		return fmt.Errorf("查询碳足迹失败: %w", err)
	}

	fmt.Printf("  总能耗:     %.4f kWh\n", resp.GetTotalEnergyKwh())
	fmt.Printf("  总碳排放:   %s\n", formatCarbonGrams(resp.GetTotalCarbonGrams()))

	if len(resp.GetFootprints()) == 0 {
		fmt.Println()
		fmt.Println("  未找到碳足迹记录")
		return nil
	}

	fmt.Println()
	printCarbonFootprintTable(resp.GetFootprints())

	return nil
}

func printCarbonFootprintTable(footprints []*proto.CarbonFootprint) {
	fmt.Println("  +----------------------+----------------+----------------+----------------+--------+")
	fmt.Println("  | 时间                 | 任务           | 节点           | 碳排放         | 等级   |")
	fmt.Println("  +----------------------+----------------+----------------+----------------+--------+")

	for _, f := range footprints {
		t := time.Unix(f.GetTimestamp(), 0).Format("2006-01-02 15:04:05")
		level := carbonLevelName(f.GetLevel())
		color := carbonLevelColor(f.GetLevel())

		jobID := f.GetJobId()
		if len(jobID) > 12 {
			jobID = jobID[:12]
		}

		nodeID := f.GetNodeId()
		if len(nodeID) > 12 {
			nodeID = nodeID[:12]
		}

		fmt.Printf("  | %s | %-14s | %-14s | %s%-14s%s | %s%-6s%s |\n",
			t, jobID, nodeID,
			color, formatCarbonGrams(f.GetCarbonGrams()), colorReset,
			color, level, colorReset,
		)
	}

	fmt.Println("  +----------------------+----------------+----------------+----------------+--------+")

	counts := make(map[proto.CarbonLevel]int)
	for _, f := range footprints {
		counts[f.GetLevel()]++
	}

	fmt.Println()
	fmt.Printf("  统计: ")
	parts := make([]string, 0)
	for level, cnt := range counts {
		color := carbonLevelColor(level)
		name := carbonLevelName(level)
		parts = append(parts, fmt.Sprintf("%s%s:%d%s", color, name, cnt, colorReset))
	}
	fmt.Println(strings.Join(parts, ", "))
}
