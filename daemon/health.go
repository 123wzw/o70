package daemon

import (
	"time"

	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
)

func RegisterHealthChecks(healthSrv *health.Server, fpgaMgr *FpgaManager) {
	healthSrv.SetServingStatus("", grpc_health_v1.HealthCheckResponse_SERVING)

	go func() {
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()
		for range ticker.C {
			status := grpc_health_v1.HealthCheckResponse_SERVING
			if !checkFpgaSubsystemHealth(fpgaMgr) {
				status = grpc_health_v1.HealthCheckResponse_NOT_SERVING
			}
			healthSrv.SetServingStatus("cluster.ClusterService", status)
		}
	}()
}

func checkFpgaSubsystemHealth(fpgaMgr *FpgaManager) bool {
	return true
}
