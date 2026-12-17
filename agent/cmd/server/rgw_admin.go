package main

import (
	"log/slog"

	"k8s.io/client-go/kubernetes"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/handlers"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/rgwadmin"
)

// newRGWAdminExecutor wires the RGW admin operations executor. It is nil when
// the operations are off, or when the agent does not know its namespace (the
// admin user lives there), so the capability is then not advertised
// (docs/specs/rgw-admin-operations.md, criteria 4 and 5). The trust pool holds
// the operator's CA bundle and the cluster's service CA, never the system roots.
func newRGWAdminExecutor(cfg *config.Config, logger *slog.Logger, lister kube.ResourceLister, typed kubernetes.Interface) handlers.RGWAdminExecutor {
	if !cfg.RGWAdminOpsEnabled || cfg.PodNamespace == "" {
		return nil
	}
	roots, err := rgwadmin.LoadRoots(cfg.RGWAdminOpsCAFile, rgwadmin.ServiceCAFile)
	if err != nil {
		logger.Error("RGW admin operations are not available: the trust bundle cannot be loaded", "error", err)
		return nil
	}
	logger.Info("RGW admin operations enabled", "namespace", cfg.PodNamespace)
	return rgwadmin.New(rgwadmin.Config{Enabled: true, AgentNamespace: cfg.PodNamespace, Roots: roots, Kube: rgwadmin.NewKube(lister, typed)})
}
