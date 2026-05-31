package cmd

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/heterocluster/hc-manager/proto"
	"github.com/spf13/cobra"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const (
	colorRed    = "\033[31m"
	colorGreen  = "\033[32m"
	colorYellow = "\033[33m"
	colorReset  = "\033[0m"
)

var (
	fpgaNodeID        string
	fpgaDeviceAddr    string
	fpgaBitstreamFile string
	fpgaBitstreamID   string
	fpgaAutoRollback  bool
	fpgaRollbackTimeout int32
	fpgaRollbackID    string
)

var fpgaUpdateCmd = &cobra.Command{
	Use:   "fpga-update",
	Short: "FPGA比特流热更新",
	Long: `执行FPGA比特流热更新，支持上下文保存/恢复和自动回滚。

更新流程：
  1. 保存当前FPGA任务上下文（寄存器快照、BRAM内容）
  2. 加载新比特流
  3. 恢复任务上下文
  4. 验证FPGA状态
  5. 完成

使用 --rollback 可对已失败的更新执行手动回滚。`,
	RunE: runFpgaUpdate,
}

func init() {
	fpgaUpdateCmd.Flags().StringVar(&fpgaNodeID, "node-id", "", "节点ID（必填）")
	fpgaUpdateCmd.Flags().StringVar(&fpgaDeviceAddr, "device-address", "", "FPGA设备PCIe地址（必填）")
	fpgaUpdateCmd.Flags().StringVar(&fpgaBitstreamFile, "bitstream-file", "", "新比特流文件路径（必填）")
	fpgaUpdateCmd.Flags().StringVar(&fpgaBitstreamID, "bitstream-id", "", "新比特流标识")
	fpgaUpdateCmd.Flags().BoolVar(&fpgaAutoRollback, "auto-rollback", true, "失败时自动回滚")
	fpgaUpdateCmd.Flags().Int32Var(&fpgaRollbackTimeout, "rollback-timeout", 120, "回滚超时秒数")
	fpgaUpdateCmd.Flags().StringVar(&fpgaRollbackID, "rollback", "", "回滚模式：指定update-id进行回滚")

	rootCmd.AddCommand(fpgaUpdateCmd)
}

func runFpgaUpdate(cmd *cobra.Command, args []string) error {
	addr := getServerAddr()

	conn, err := grpc.Dial(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return fmt.Errorf("连接gRPC服务器失败: %w", err)
	}
	defer conn.Close()

	client := proto.NewClusterServiceClient(conn)

	if fpgaRollbackID != "" {
		return runRollback(client)
	}

	return runHotUpdate(client)
}

func runHotUpdate(client proto.ClusterServiceClient) error {
	if fpgaNodeID == "" {
		return fmt.Errorf("--node-id 是必填参数")
	}
	if fpgaDeviceAddr == "" {
		return fmt.Errorf("--device-address 是必填参数")
	}
	if fpgaBitstreamFile == "" {
		return fmt.Errorf("--bitstream-file 是必填参数")
	}

	bitstreamData, err := os.ReadFile(fpgaBitstreamFile)
	if err != nil {
		return fmt.Errorf("读取比特流文件失败: %w", err)
	}

	fmt.Printf("比特流文件: %s (%d bytes)\n", fpgaBitstreamFile, len(bitstreamData))
	fmt.Printf("目标设备: %s @ 节点 %s\n", fpgaDeviceAddr, fpgaNodeID)
	fmt.Printf("自动回滚: %v\n", fpgaAutoRollback)
	fmt.Println()

	req := &proto.FpgaHotUpdateRequest{
		NodeId:               fpgaNodeID,
		DeviceAddress:        fpgaDeviceAddr,
		NewBitstreamData:     bitstreamData,
		NewBitstreamId:       fpgaBitstreamID,
		AutoRollbackOnFailure: fpgaAutoRollback,
		RollbackTimeoutSeconds: fpgaRollbackTimeout,
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	stream, err := client.FpgaHotUpdate(ctx, req)
	if err != nil {
		return fmt.Errorf("启动热更新失败: %w", err)
	}

	var updateID string
	var rollbackAvailable bool

	for {
		select {
		case sig := <-sigCh:
			fmt.Printf("\n%s收到中断信号 %v%s\n", colorYellow, sig, colorReset)
			if rollbackAvailable {
				fmt.Printf("%s是否执行回滚？[y/N]: %s", colorYellow, colorReset)
				reader := bufio.NewReader(os.Stdin)
				input, _ := reader.ReadString('\n')
				input = strings.TrimSpace(strings.ToLower(input))
				if input == "y" || input == "yes" {
					cancel()
					return doRollback(client, updateID)
				}
			}
			cancel()
			return fmt.Errorf("用户中断更新")
		default:
		}

		progress, err := stream.Recv()
		if err == io.EOF {
			fmt.Println()
			fmt.Printf("%s热更新流程结束%s\n", colorGreen, colorReset)
			return nil
		}
		if err != nil {
			fmt.Printf("\n%s更新失败: %v%s\n", colorRed, err, colorReset)
			if rollbackAvailable && updateID != "" {
				fmt.Printf("%s尝试执行回滚...%s\n", colorYellow, colorReset)
				return doRollback(client, updateID)
			}
			return fmt.Errorf("接收更新进度失败: %w", err)
		}

		updateID = progress.UpdateId
		rollbackAvailable = progress.RollbackAvailable

		printProgressBar(progress)

		if progress.Phase == proto.FpgaUpdatePhase_FPGA_UPDATE_PHASE_COMPLETED {
			fmt.Println()
			fmt.Printf("%sFPGA热更新成功完成！%s\n", colorGreen, colorReset)
			fmt.Printf("  Update ID: %s\n", updateID)
			fmt.Printf("  新比特流: %s\n", progress.NewBitstreamId)
			return nil
		}

		if progress.Phase == proto.FpgaUpdatePhase_FPGA_UPDATE_PHASE_FAILED {
			fmt.Println()
			fmt.Printf("%s热更新失败: %s%s\n", colorRed, progress.Message, colorReset)
			if rollbackAvailable && fpgaAutoRollback {
				fmt.Printf("%s自动回滚已触发%s\n", colorYellow, colorReset)
			}
			return fmt.Errorf("热更新失败: %s", progress.Message)
		}

		if progress.Phase == proto.FpgaUpdatePhase_FPGA_UPDATE_PHASE_ROLLBACK_COMPLETED {
			fmt.Println()
			fmt.Printf("%s回滚已完成%s\n", colorYellow, colorReset)
			return fmt.Errorf("热更新失败，已回滚至原始状态")
		}
	}
}

func printProgressBar(progress *proto.FpgaHotUpdateProgress) {
	percent := progress.ProgressPercent
	width := 20
	filled := int(percent / 100 * float64(width))
	empty := width - filled

	bar := strings.Repeat("█", filled) + strings.Repeat("░", empty)

	phaseName := phaseNameCN(progress.Phase)

	var color string
	switch progress.Phase {
	case proto.FpgaUpdatePhase_FPGA_UPDATE_PHASE_COMPLETED:
		color = colorGreen
	case proto.FpgaUpdatePhase_FPGA_UPDATE_PHASE_FAILED:
		color = colorRed
	case proto.FpgaUpdatePhase_FPGA_UPDATE_PHASE_ROLLING_BACK,
		proto.FpgaUpdatePhase_FPGA_UPDATE_PHASE_ROLLBACK_COMPLETED:
		color = colorYellow
	default:
		color = ""
	}

	reset := ""
	if color != "" {
		reset = colorReset
	}

	fmt.Printf("\r  [%s%s%s] %5.1f%% - %s", color, bar, reset, percent, phaseName)

	if progress.Message != "" {
		fmt.Printf(" | %s", progress.Message)
	}
}

func phaseNameCN(phase proto.FpgaUpdatePhase) string {
	switch phase {
	case proto.FpgaUpdatePhase_FPGA_UPDATE_PHASE_SAVE_CONTEXT:
		return "保存上下文"
	case proto.FpgaUpdatePhase_FPGA_UPDATE_PHASE_LOAD_BITSTREAM:
		return "加载比特流"
	case proto.FpgaUpdatePhase_FPGA_UPDATE_PHASE_RESTORE_CONTEXT:
		return "恢复上下文"
	case proto.FpgaUpdatePhase_FPGA_UPDATE_PHASE_VERIFY:
		return "验证"
	case proto.FpgaUpdatePhase_FPGA_UPDATE_PHASE_COMPLETED:
		return "完成"
	case proto.FpgaUpdatePhase_FPGA_UPDATE_PHASE_ROLLING_BACK:
		return "回滚中"
	case proto.FpgaUpdatePhase_FPGA_UPDATE_PHASE_ROLLBACK_COMPLETED:
		return "回滚完成"
	case proto.FpgaUpdatePhase_FPGA_UPDATE_PHASE_FAILED:
		return "失败"
	default:
		return "未知"
	}
}

func runRollback(client proto.ClusterServiceClient) error {
	if fpgaRollbackID == "" {
		return fmt.Errorf("--rollback 需要指定 update-id")
	}
	if fpgaDeviceAddr == "" {
		return fmt.Errorf("--device-address 是必填参数")
	}
	return doRollback(client, fpgaRollbackID)
}

func doRollback(client proto.ClusterServiceClient, updateID string) error {
	fmt.Printf("执行回滚: Update ID = %s\n", updateID)

	req := &proto.FpgaRollbackRequest{
		UpdateId:      updateID,
		NodeId:        fpgaNodeID,
		DeviceAddress: fpgaDeviceAddr,
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	resp, err := client.FpgaRollback(ctx, req)
	if err != nil {
		fmt.Printf("%s回滚请求失败: %v%s\n", colorRed, err, colorReset)
		return fmt.Errorf("回滚请求失败: %w", err)
	}

	if resp.Success {
		fmt.Printf("%s回滚成功: %s%s\n", colorGreen, resp.Message, colorReset)
		if resp.RestoredContext != nil {
			fmt.Printf("  设备: %s\n", resp.RestoredContext.DeviceAddress)
			fmt.Printf("  比特流: %s\n", resp.RestoredContext.BitstreamId)
		}
		return nil
	}

	fmt.Printf("%s回滚失败: %s%s\n", colorRed, resp.Message, colorReset)
	return fmt.Errorf("回滚失败: %s", resp.Message)
}
