package daemon

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	pb "github.com/heterocluster/hc-manager/proto"
	"github.com/heterocluster/hc-manager/pkg/carbon"
	"github.com/heterocluster/hc-manager/pkg/collector"
	"github.com/heterocluster/hc-manager/pkg/scheduler"
	"github.com/heterocluster/hc-manager/pkg/storage"
	"go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
)

type Config struct {
	ListenAddr    string
	EtcdEndpoints []string
	CollectInterval time.Duration
	NodeID        string
}

func Run(cfg Config) error {
	etcdClient, err := clientv3.New(clientv3.Config{
		Endpoints:   cfg.EtcdEndpoints,
		DialTimeout: 5 * time.Second,
	})
	if err != nil {
		return fmt.Errorf("connect etcd: %w", err)
	}
	defer etcdClient.Close()

	store, err := storage.NewEtcdStore(etcdClient)
	if err != nil {
		return fmt.Errorf("init storage: %w", err)
	}

	fpgaMgr := NewFpgaManager()

	hotUpdateMgr := NewFpgaHotUpdateManager(fpgaMgr)

	coll := collector.New(cfg.NodeID, store)

	budgetStore := newInfluxBudgetStore()
	budgetMgr := scheduler.NewEnergyBudgetManager(budgetStore)

	intensityProvider := carbon.NewStaticIntensityProvider()
	carbonTracker := carbon.NewCarbonTracker(intensityProvider)

	srv := NewClusterServer(store, fpgaMgr, coll, hotUpdateMgr, budgetMgr, carbonTracker)

	grpcSrv := grpc.NewServer()
	pb.RegisterClusterServiceServer(grpcSrv, srv)

	healthSrv := health.NewServer()
	grpc_health_v1.RegisterHealthServer(grpcSrv, healthSrv)
	RegisterHealthChecks(healthSrv, fpgaMgr)

	collectCtx, collectCancel := context.WithCancel(context.Background())
	defer collectCancel()
	go collectLoop(collectCtx, coll, cfg.CollectInterval)

	lis, err := net.Listen("tcp", cfg.ListenAddr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", cfg.ListenAddr, err)
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	srvErr := make(chan error, 1)
	go func() {
		srvErr <- grpcSrv.Serve(lis)
	}()

	select {
	case sig := <-sigCh:
		fmt.Fprintf(os.Stderr, "received signal %v, shutting down...\n", sig)
	case err := <-srvErr:
		return err
	}

	collectCancel()
	healthSrv.Shutdown()
	grpcSrv.GracefulStop()

	return nil
}

func collectLoop(ctx context.Context, coll *collector.Collector, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	coll.Collect(ctx)

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			coll.Collect(ctx)
		}
	}
}

type influxBudgetStore struct{}

func newInfluxBudgetStore() *influxBudgetStore {
	return &influxBudgetStore{}
}

func (s *influxBudgetStore) GetCurrentEnergyUsage(period string) (float64, error) {
	return 0, nil
}
