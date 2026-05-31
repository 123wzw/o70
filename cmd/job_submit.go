package cmd

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/heterocluster/hc-manager/proto"
	"github.com/spf13/cobra"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

var (
	jobName      string
	jobCommand   string
	jobAffinity  []string
	jobEnv       []string
	jobPriority  uint32
)

var jobSubmitCmd = &cobra.Command{
	Use:   "job-submit",
	Short: "提交异构调度任务",
	Long: `提交支持异构设备调度的计算任务。

设备亲和性约束格式：type:min_count[:min_memory][:model]
示例：
  --affinity cpu:4
  --affinity gpu:2:8GB:A100
  --affinity fpga:1::Xilinx`,
	RunE: runJobSubmit,
}

func init() {
	jobSubmitCmd.Flags().StringVar(&jobName, "name", "", "任务名称（必填）")
	jobSubmitCmd.Flags().StringVar(&jobCommand, "command", "", "执行命令（必填）")
	jobSubmitCmd.Flags().StringArrayVar(&jobAffinity, "affinity", nil, "设备亲和性约束（可多次指定）")
	jobSubmitCmd.Flags().StringArrayVar(&jobEnv, "env", nil, "环境变量（KEY=VALUE格式，可多次指定）")
	jobSubmitCmd.Flags().Uint32Var(&jobPriority, "priority", 0, "任务优先级")

	jobSubmitCmd.MarkFlagRequired("name")
	jobSubmitCmd.MarkFlagRequired("command")

	rootCmd.AddCommand(jobSubmitCmd)
}

func runJobSubmit(cmd *cobra.Command, args []string) error {
	affinities, err := parseAffinities(jobAffinity)
	if err != nil {
		return fmt.Errorf("解析亲和性约束失败: %w", err)
	}

	envMap, err := parseEnvVars(jobEnv)
	if err != nil {
		return fmt.Errorf("解析环境变量失败: %w", err)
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

	spec := &proto.JobSpec{
		Name:       jobName,
		Command:    jobCommand,
		Affinities: affinities,
		Env:        envMap,
		Priority:   jobPriority,
	}

	resp, err := client.SubmitJob(ctx, &proto.SubmitRequest{Spec: spec})
	if err != nil {
		return fmt.Errorf("提交任务失败: %w", err)
	}

	if resp.Accepted {
		fmt.Printf("任务已接受，Job ID: %s\n", resp.JobId)
	} else {
		fmt.Fprintf(os.Stderr, "任务被拒绝: %s\n", resp.Message)
		os.Exit(1)
	}
	return nil
}

func parseAffinities(raw []string) ([]*proto.DeviceAffinity, error) {
	var result []*proto.DeviceAffinity
	for _, a := range raw {
		affinity, err := parseSingleAffinity(a)
		if err != nil {
			return nil, fmt.Errorf("%q: %w", a, err)
		}
		result = append(result, affinity)
	}
	return result, nil
}

func parseSingleAffinity(raw string) (*proto.DeviceAffinity, error) {
	parts := strings.Split(raw, ":")
	if len(parts) < 2 {
		return nil, fmt.Errorf("格式错误，至少需要 type:min_count")
	}

	dt, err := parseDeviceType(parts[0])
	if err != nil {
		return nil, err
	}

	count, err := strconv.ParseUint(parts[1], 10, 32)
	if err != nil {
		return nil, fmt.Errorf("min_count 无效: %w", err)
	}

	affinity := &proto.DeviceAffinity{
		DeviceType: dt,
		MinCount:   uint32(count),
		Mandatory:  true,
	}

	if len(parts) > 2 && parts[2] != "" {
		memBytes, err := parseMemoryString(parts[2])
		if err != nil {
			return nil, fmt.Errorf("min_memory 无效: %w", err)
		}
		affinity.MinMemoryBytes = memBytes
	}

	if len(parts) > 3 && parts[3] != "" {
		affinity.ModelPattern = parts[3]
	}

	return affinity, nil
}

func parseDeviceType(s string) (proto.DeviceType, error) {
	switch strings.ToUpper(s) {
	case "CPU":
		return proto.DeviceType_DEVICE_TYPE_CPU, nil
	case "GPU":
		return proto.DeviceType_DEVICE_TYPE_GPU, nil
	case "FPGA":
		return proto.DeviceType_DEVICE_TYPE_FPGA, nil
	default:
		return proto.DeviceType_DEVICE_TYPE_UNSPECIFIED, fmt.Errorf("未知设备类型: %s", s)
	}
}

func parseMemoryString(s string) (uint64, error) {
	s = strings.TrimSpace(strings.ToUpper(s))
	multiplier := uint64(1)

	if strings.HasSuffix(s, "GB") {
		multiplier = 1024 * 1024 * 1024
		s = strings.TrimSuffix(s, "GB")
	} else if strings.HasSuffix(s, "MB") {
		multiplier = 1024 * 1024
		s = strings.TrimSuffix(s, "MB")
	} else if strings.HasSuffix(s, "KB") {
		multiplier = 1024
		s = strings.TrimSuffix(s, "KB")
	} else if strings.HasSuffix(s, "B") {
		s = strings.TrimSuffix(s, "B")
	}

	val, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return 0, fmt.Errorf("内存值无效: %w", err)
	}
	return uint64(val * float64(multiplier)), nil
}

func parseEnvVars(raw []string) (map[string]string, error) {
	result := make(map[string]string)
	for _, e := range raw {
		parts := strings.SplitN(e, "=", 2)
		if len(parts) != 2 {
			return nil, fmt.Errorf("环境变量格式错误，需要 KEY=VALUE: %q", e)
		}
		result[parts[0]] = parts[1]
	}
	return result, nil
}
