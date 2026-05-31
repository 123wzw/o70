package cmd

import (
	"context"
	"fmt"
	"strings"

	"github.com/heterocluster/hc-manager/proto"
	"github.com/spf13/cobra"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

var (
	budgetPeriod  string
	budgetLimitKWh float64
)

var energyBudgetCmd = &cobra.Command{
	Use:   "energy-budget",
	Short: "能耗预算管理",
	Long: `设置和查询集群级能耗预算。
支持设置日/月能耗上限，当用量接近上限时调度器会自动降低非紧急任务优先级。

示例：
  hc energy-budget set --period daily --limit 1000.0
  hc energy-budget get --period monthly`,
}

var energyBudgetSetCmd = &cobra.Command{
	Use:   "set",
	Short: "设置能耗预算",
	RunE:  runSetBudget,
}

var energyBudgetGetCmd = &cobra.Command{
	Use:   "get",
	Short: "查询能耗预算",
	RunE:  runGetBudget,
}

func init() {
	energyBudgetSetCmd.Flags().StringVar(&budgetPeriod, "period", "daily", "预算周期 (daily/monthly)")
	energyBudgetSetCmd.Flags().Float64Var(&budgetLimitKWh, "limit", 0, "能耗上限 (kWh)，必须为正数")
	energyBudgetGetCmd.Flags().StringVar(&budgetPeriod, "period", "daily", "预算周期 (daily/monthly)")

	energyBudgetCmd.AddCommand(energyBudgetSetCmd)
	energyBudgetCmd.AddCommand(energyBudgetGetCmd)
	rootCmd.AddCommand(energyBudgetCmd)
}

func parsePeriod(period string) (proto.BudgetPeriod, error) {
	switch strings.ToLower(period) {
	case "daily", "day":
		return proto.BudgetPeriod_BUDGET_PERIOD_DAILY, nil
	case "monthly", "month":
		return proto.BudgetPeriod_BUDGET_PERIOD_MONTHLY, nil
	default:
		return proto.BudgetPeriod_BUDGET_PERIOD_UNSPECIFIED, fmt.Errorf("无效的预算周期: %s (支持 daily/monthly)", period)
	}
}

func runSetBudget(cmd *cobra.Command, args []string) error {
	if budgetLimitKWh <= 0 {
		return fmt.Errorf("--limit 必须为正数")
	}

	period, err := parsePeriod(budgetPeriod)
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

	resp, err := client.SetEnergyBudget(ctx, &proto.SetEnergyBudgetRequest{
		Period:        period,
		EnergyLimitKwh: budgetLimitKWh,
	})
	if err != nil {
		return fmt.Errorf("设置能耗预算失败: %w", err)
	}

	fmt.Printf("%s能耗预算设置成功%s\n", colorGreen, colorReset)
	printBudgetInfo(resp.Budget)
	return nil
}

func runGetBudget(cmd *cobra.Command, args []string) error {
	period, err := parsePeriod(budgetPeriod)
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

	resp, err := client.GetEnergyBudget(ctx, &proto.GetEnergyBudgetRequest{Period: period})
	if err != nil {
		return fmt.Errorf("查询能耗预算失败: %w", err)
	}

	printBudgetInfo(resp.Budget)
	return nil
}

func printBudgetInfo(b *proto.EnergyBudget) {
	var periodStr string
	switch b.GetPeriod() {
	case proto.BudgetPeriod_BUDGET_PERIOD_DAILY:
		periodStr = "每日"
	case proto.BudgetPeriod_BUDGET_PERIOD_MONTHLY:
		periodStr = "每月"
	}

	ratio := b.GetUsageRatio() * 100

	var ratioColor string
	switch {
	case ratio >= 95:
		ratioColor = colorRed
	case ratio >= 85:
		ratioColor = colorYellow
	default:
		ratioColor = colorGreen
	}

	fmt.Printf("  周期:       %s\n", periodStr)
	fmt.Printf("  上限:       %.2f kWh\n", b.GetEnergyLimitKwh())
	fmt.Printf("  当前用量:   %.2f kWh\n", b.GetCurrentUsageKwh())
	fmt.Printf("  使用率:     %s%.1f%%%s\n", ratioColor, ratio, colorReset)
	if b.GetThrottlingActive() {
		fmt.Printf("  状态:       %s节流中 - 非紧急任务已降优先级%s\n", colorYellow, colorReset)
	} else {
		fmt.Printf("  状态:       %s正常%s\n", colorGreen, colorReset)
	}
}
