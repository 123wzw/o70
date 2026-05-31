package main

import (
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/heterocluster/hc-manager/cmd"
)

func main() {
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		sig := <-sigCh
		fmt.Fprintf(os.Stderr, "\n收到信号 %v，正在退出...\n", sig)
		os.Exit(130)
	}()

	cmd.Execute()
}
