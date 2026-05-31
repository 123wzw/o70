package cmd

import (
	"fmt"
	"os"
	"time"

	"github.com/spf13/cobra"
	"github.com/spf13/viper"
)

var (
	cfgFile string
	server  string
	timeout time.Duration
)

var rootCmd = &cobra.Command{
	Use:   "hc-manager",
	Short: "异构集群管理工具",
	Long:  "hc-manager 是异构集群管理系统的命令行客户端，支持集群拓扑扫描、任务调度、实时监控、能耗分析和节点诊断。",
	PersistentPreRunE: func(cmd *cobra.Command, args []string) error {
		return initConfig()
	},
}

func Execute() {
	if err := rootCmd.Execute(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func init() {
	rootCmd.PersistentFlags().StringVar(&cfgFile, "config", "", "配置文件路径")
	rootCmd.PersistentFlags().StringVar(&server, "server", "", "gRPC服务器地址")
	rootCmd.PersistentFlags().DurationVar(&timeout, "timeout", 30*time.Second, "请求超时时间")

	viper.BindPFlag("server", rootCmd.PersistentFlags().Lookup("server"))
	viper.BindPFlag("timeout", rootCmd.PersistentFlags().Lookup("timeout"))
}

func initConfig() error {
	if cfgFile != "" {
		viper.SetConfigFile(cfgFile)
	} else {
		viper.SetConfigName("config")
		viper.SetConfigType("yaml")
		viper.AddConfigPath("/etc/hc-manager")
		viper.AddConfigPath("$HOME/.hc-manager")
		viper.AddConfigPath("./configs")
	}

	viper.AutomaticEnv()

	if err := viper.ReadInConfig(); err != nil {
		if _, ok := err.(viper.ConfigFileNotFoundError); !ok {
			return fmt.Errorf("读取配置文件失败: %w", err)
		}
	}
	return nil
}

func getServerAddr() string {
	if server != "" {
		return server
	}
	if v := viper.GetString("server"); v != "" {
		return v
	}
	return "localhost:50051"
}

func getTimeout() time.Duration {
	if timeout != 0 {
		return timeout
	}
	if v := viper.GetDuration("timeout"); v != 0 {
		return v
	}
	return 30 * time.Second
}
