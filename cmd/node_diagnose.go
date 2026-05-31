package cmd

import (
	"context"
	"fmt"
	"os"
	"strings"

	"github.com/heterocluster/hc-manager/proto"
	"github.com/spf13/cobra"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

var (
	diagnoseNodeID     string
	diagnoseDeviceTypes []string
	diagnoseDeep       bool
)

var nodeDiagnoseCmd = &cobra.Command{
	Use:   "node-diagnose",
	Short: "节点健康检查",
	Long: `对指定节点进行健康检查，检测GPU显存错误、FPGA比特流完整性、PCIe链路状态等问题。

支持检查的设备类型：cpu, gpu, fpga
使用 --deep 开启深度检查模式（耗时更长，检测更全面）。`,
	RunE: runNodeDiagnose,
}

func init() {
	nodeDiagnoseCmd.Flags().StringVar(&diagnoseNodeID, "node-id", "", "节点ID（必填）")
	nodeDiagnoseCmd.Flags().StringSliceVar(&diagnoseDeviceTypes, "device-types", []string{"cpu", "gpu", "fpga"}, "检查设备类型")
	nodeDiagnoseCmd.Flags().BoolVar(&diagnoseDeep, "deep", false, "深度检查模式")

	nodeDiagnoseCmd.MarkFlagRequired("node-id")

	rootCmd.AddCommand(nodeDiagnoseCmd)
}

func runNodeDiagnose(cmd *cobra.Command, args []string) error {
	deviceTypes, err := parseDeviceTypes(diagnoseDeviceTypes)
	if err != nil {
		return err
	}

	addr := getServerAddr()
	t := getTimeout()

	if diagnoseDeep {
		t = t * 3
	}

	conn, err := grpc.Dial(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return fmt.Errorf("连接gRPC服务器失败: %w", err)
	}
	defer conn.Close()

	client := proto.NewClusterServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), t)
	defer cancel()

	req := &proto.DiagnoseRequest{
		NodeId:      diagnoseNodeID,
		DeviceTypes: deviceTypes,
		DeepCheck:   diagnoseDeep,
	}

	result, err := client.DiagnoseNode(ctx, req)
	if err != nil {
		return fmt.Errorf("节点诊断失败: %w", err)
	}

	printDiagnoseResult(result)

	if !result.Healthy {
		os.Exit(1)
	}
	return nil
}

func parseDeviceTypes(types []string) ([]proto.DeviceType, error) {
	var result []proto.DeviceType
	for _, t := range types {
		dt, err := parseDeviceType(t)
		if err != nil {
			return nil, err
		}
		result = append(result, dt)
	}
	return result, nil
}

func printDiagnoseResult(result *proto.DiagnoseResult) {
	overallStatus := "✓ 健康"
	if !result.Healthy {
		overallStatus = "✗ 异常"
	}

	fmt.Printf("节点诊断报告 - %s\n", result.NodeId)
	fmt.Printf("================================\n")
	fmt.Printf("整体状态: %s\n", overallStatus)
	fmt.Printf("================================\n\n")

	if len(result.Diagnostics) == 0 {
		fmt.Println("无诊断结果")
		return
	}

	for i, d := range result.Diagnostics {
		status := "✓"
		if !d.Healthy {
			status = "✗"
		}

		fmt.Printf("[%d] %s %s (%s)\n", i+1, status, d.DeviceId, deviceTypeName(d.DeviceType))

		if d.Message != "" {
			fmt.Printf("    消息: %s\n", d.Message)
		}

		if len(d.Details) > 0 {
			fmt.Printf("    详情:\n")
			for k, v := range d.Details {
				fmt.Printf("      %s: %s\n", k, v)
			}
		}

		printDeviceSpecificDetails(d)
		fmt.Println()
	}
}

func printDeviceSpecificDetails(d *proto.DeviceDiagnostic) {
	switch d.DeviceType {
	case proto.DeviceType_DEVICE_TYPE_GPU:
		if d.Details != nil {
			if ecc, ok := d.Details["ecc_errors"]; ok && ecc != "0" {
				fmt.Printf("    [GPU] 显存ECC错误: %s\n", ecc)
			}
			if temp, ok := d.Details["temperature"]; ok {
				fmt.Printf("    [GPU] 温度: %s\n", temp)
			}
		}
	case proto.DeviceType_DEVICE_TYPE_FPGA:
		if d.Details != nil {
			if integrity, ok := d.Details["bitstream_integrity"]; ok {
				fmt.Printf("    [FPGA] 比特流完整性: %s\n", integrity)
			}
			if pciStatus, ok := d.Details["pcie_link_status"]; ok {
				fmt.Printf("    [FPGA] PCIe链路状态: %s\n", pciStatus)
			}
		}
	case proto.DeviceType_DEVICE_TYPE_CPU:
		if d.Details != nil {
			if mce, ok := d.Details["mce_errors"]; ok && mce != "0" {
				fmt.Printf("    [CPU] MCE错误: %s\n", mce)
			}
		}
	}

	if d.Details != nil {
		if pciAddr, ok := d.Details["pci_address"]; ok {
			if linkUp, ok2 := d.Details["pcie_link_up"]; ok2 {
				fmt.Printf("    [PCIe] %s 链路: %s\n", pciAddr, formatLinkStatus(linkUp))
			}
		}
	}
}

func formatLinkStatus(linkUp string) string {
	if strings.EqualFold(linkUp, "true") || linkUp == "1" {
		return "UP"
	}
	return "DOWN"
}
