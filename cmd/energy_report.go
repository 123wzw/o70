package cmd

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/heterocluster/hc-manager/proto"
	"github.com/spf13/cobra"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

var (
	energyStart       string
	energyEnd         string
	energyNode        string
	energyGranularity string
	energyFormat      string
	energyOutput      string
)

var energyReportCmd = &cobra.Command{
	Use:   "energy-report",
	Short: "生成能耗分析报告",
	Long: `生成异构集群能耗分析报告。

必须参数：
  --start  开始时间（RFC3339格式，如 2024-01-01T00:00:00Z）
  --end    结束时间（RFC3339格式）

注意：start 和 end 为必须参数，防止大范围查询导致 OOM。
若未指定，默认使用最近24小时并给出提示。`,
	RunE: runEnergyReport,
}

func init() {
	energyReportCmd.Flags().StringVar(&energyStart, "start", "", "开始时间（RFC3339格式）")
	energyReportCmd.Flags().StringVar(&energyEnd, "end", "", "结束时间（RFC3339格式）")
	energyReportCmd.Flags().StringVar(&energyNode, "node", "", "指定节点ID（可选）")
	energyReportCmd.Flags().StringVar(&energyGranularity, "granularity", "5m", "时间粒度 (1m/5m/1h)")
	energyReportCmd.Flags().StringVar(&energyFormat, "format", "text", "输出格式 (text/json/csv)")
	energyReportCmd.Flags().StringVar(&energyOutput, "output", "", "输出文件路径（默认输出到终端）")

	rootCmd.AddCommand(energyReportCmd)
}

func runEnergyReport(cmd *cobra.Command, args []string) error {
	var startTime, endTime time.Time
	var err error
	useDefaultRange := false

	if energyStart == "" || energyEnd == "" {
		useDefaultRange = true
		endTime = time.Now()
		startTime = endTime.Add(-24 * time.Hour)
		fmt.Fprintf(os.Stderr, "[提示] 未指定时间范围，默认使用最近24小时。大范围查询可能导致OOM，建议明确指定 --start 和 --end。\n\n")
	} else {
		startTime, err = time.Parse(time.RFC3339, energyStart)
		if err != nil {
			return fmt.Errorf("解析 --start 失败，请使用RFC3339格式: %w", err)
		}
		endTime, err = time.Parse(time.RFC3339, energyEnd)
		if err != nil {
			return fmt.Errorf("解析 --end 失败，请使用RFC3339格式: %w", err)
		}
	}

	if !useDefaultRange {
		duration := endTime.Sub(startTime)
		if duration > 7*24*time.Hour {
			fmt.Fprintf(os.Stderr, "[警告] 查询范围超过7天（%v），可能消耗大量内存，请考虑缩小范围或增大时间粒度。\n", duration)
		}
	}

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

	query := &proto.EnergyQuery{
		NodeId:      energyNode,
		StartTime:   startTime.Unix(),
		EndTime:     endTime.Unix(),
		Granularity: energyGranularity,
	}

	resp, err := client.QueryEnergy(ctx, query)
	if err != nil {
		return fmt.Errorf("查询能耗数据失败: %w", err)
	}

	return outputEnergyReport(resp)
}

func outputEnergyReport(data *proto.EnergyData) error {
	var writer *os.File
	var err error

	if energyOutput != "" {
		writer, err = os.Create(energyOutput)
		if err != nil {
			return fmt.Errorf("创建输出文件失败: %w", err)
		}
		defer writer.Close()
	} else {
		writer = os.Stdout
	}

	switch strings.ToLower(energyFormat) {
	case "json":
		return outputEnergyJSON(writer, data)
	case "csv":
		return outputEnergyCSV(writer, data)
	default:
		return outputEnergyText(writer, data)
	}
}

func outputEnergyJSON(w *os.File, data *proto.EnergyData) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(data)
}

func outputEnergyCSV(w *os.File, data *proto.EnergyData) error {
	cw := csv.NewWriter(w)
	defer cw.Flush()

	cw.Write([]string{"timestamp", "value", "tags"})

	for _, point := range data.Points {
		tagStr := formatTags(point.Tags)
		cw.Write([]string{
			time.Unix(point.Timestamp, 0).Format(time.RFC3339),
			fmt.Sprintf("%.2f", point.Value),
			tagStr,
		})
	}

	fmt.Fprintf(w, "\n# 节点: %s, PUE: %.2f, FLOPS/W: %.2f, 总功耗: %.1fW, IT功耗: %.1fW, 制冷功耗: %.1fW\n",
		data.NodeId, data.Pue, data.FlopsPerWatt,
		data.TotalPowerWatts, data.ItPowerWatts, data.CoolingPowerWatts)

	return nil
}

func outputEnergyText(w *os.File, data *proto.EnergyData) error {
	fmt.Fprintf(w, "能耗分析报告 - 节点: %s\n", data.NodeId)
	fmt.Fprintf(w, "================================\n")
	fmt.Fprintf(w, "PUE:            %.2f\n", data.Pue)
	fmt.Fprintf(w, "FLOPS/W:        %.2f\n", data.FlopsPerWatt)
	fmt.Fprintf(w, "总功耗:         %.1f W\n", data.TotalPowerWatts)
	fmt.Fprintf(w, "IT设备功耗:     %.1f W\n", data.ItPowerWatts)
	fmt.Fprintf(w, "制冷功耗:       %.1f W\n", data.CoolingPowerWatts)
	fmt.Fprintf(w, "数据点数:       %d\n", len(data.Points))
	fmt.Fprintf(w, "================================\n\n")

	if len(data.Points) > 0 {
		tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
		fmt.Fprintln(tw, "时间\t数值\t标签")
		fmt.Fprintln(tw, "----\t----\t----")

		maxRows := 50
		displayPoints := data.Points
		if len(displayPoints) > maxRows {
			displayPoints = displayPoints[:maxRows]
		}

		for _, point := range displayPoints {
			ts := time.Unix(point.Timestamp, 0).Format("2006-01-02 15:04:05")
			tagStr := formatTags(point.Tags)
			fmt.Fprintf(tw, "%s\t%.2f\t%s\n", ts, point.Value, tagStr)
		}
		tw.Flush()

		if len(data.Points) > maxRows {
			fmt.Fprintf(w, "\n... 共 %d 条数据，仅显示前 %d 条\n", len(data.Points), maxRows)
		}
	}
	return nil
}

func formatTags(tags map[string]string) string {
	if len(tags) == 0 {
		return ""
	}
	var parts []string
	for k, v := range tags {
		parts = append(parts, fmt.Sprintf("%s=%s", k, v))
	}
	return strings.Join(parts, ",")
}
