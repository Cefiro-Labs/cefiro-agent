package health

import (
	"context"
	"errors"
	"os"
	"runtime"
	rtmetrics "runtime/metrics"
	"strconv"
	"strings"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/auth"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/k8s"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/saas"

	"k8s.io/client-go/kubernetes"
)

// APIHealthChecker verifies connectivity with the external API
type APIHealthChecker struct {
	name      string
	apiClient *saas.Client
}

// NewAPIHealthChecker creates a new health checker for the API
func NewAPIHealthChecker(apiClient *saas.Client) *APIHealthChecker {
	return &APIHealthChecker{
		name:      "api_connectivity",
		apiClient: apiClient,
	}
}

// CheckHealth implements HealthChecker.
//
// This reflects the REAL state of the gRPC link to the API, not merely whether
// a client object was allocated. Because the health service gates the
// Kubernetes readiness probe, this is what makes the pod report 1/1 only once
// the agent is actually connected to the API — closing the window where the UI
// showed the agent "online" while the pod was still 0/1.
func (ahc *APIHealthChecker) CheckHealth(ctx context.Context) ComponentHealth {
	if ahc.apiClient == nil {
		return ComponentHealth{
			Status:  HealthStatusUnhealthy,
			Message: "API client is not initialized",
		}
	}

	if !ahc.apiClient.IsConnected() {
		return ComponentHealth{
			Status:  HealthStatusUnhealthy,
			Message: "gRPC connection to API is not ready",
			Details: map[string]interface{}{
				"connected": false,
			},
		}
	}

	return ComponentHealth{
		Status:  HealthStatusHealthy,
		Message: "API connectivity is healthy",
		Details: map[string]interface{}{
			"connected": true,
		},
	}
}

// GetName implements HealthChecker
func (ahc *APIHealthChecker) GetName() string {
	return ahc.name
}

// TokenManagerHealthChecker reports whether the token manager holds a usable
// token. It depends on the token status alone (the cached token and the
// rejection flag), so a health check can never request an OAuth token; a
// missing token manager fails closed.
type TokenManagerHealthChecker struct {
	name         string
	tokenManager auth.TokenStatus
}

// NewTokenManagerHealthChecker creates a new health checker for the token manager
func NewTokenManagerHealthChecker(tokenManager auth.TokenStatus) *TokenManagerHealthChecker {
	return &TokenManagerHealthChecker{
		name:         "token_manager",
		tokenManager: tokenManager,
	}
}

// CheckHealth implements HealthChecker
func (tmhc *TokenManagerHealthChecker) CheckHealth(_ context.Context) ComponentHealth {
	if tmhc.tokenManager == nil {
		return ComponentHealth{
			Status:  HealthStatusUnhealthy,
			Message: "Token manager is not initialized",
		}
	}

	// CachedToken returns a non-empty token or an error.
	token, err := tmhc.tokenManager.CachedToken()
	if err != nil {
		details := map[string]interface{}{"error": err.Error()}
		// A rejected client is not an outage: retrying cannot fix it until the
		// credentials change. Say so on /health/ready instead of a generic error.
		details["credentials_rejected"] = tmhc.tokenManager.CredentialsRejected()
		return ComponentHealth{
			Status:  HealthStatusUnhealthy,
			Message: "Failed to retrieve token: " + err.Error(),
			Details: details,
		}
	}

	return ComponentHealth{
		Status:  HealthStatusHealthy,
		Message: "Token manager is healthy",
		Details: map[string]interface{}{
			"has_token":    true,
			"token_length": len(token),
		},
	}
}

// GetName implements HealthChecker
func (tmhc *TokenManagerHealthChecker) GetName() string {
	return tmhc.name
}

// KubernetesHealthChecker verifies connectivity with Kubernetes
type KubernetesHealthChecker struct {
	name      string
	k8sClient kubernetes.Interface
}

// NewKubernetesHealthChecker creates a new health checker for Kubernetes
func NewKubernetesHealthChecker(k8sClient kubernetes.Interface) *KubernetesHealthChecker {
	return &KubernetesHealthChecker{
		name:      "kubernetes_connectivity",
		k8sClient: k8sClient,
	}
}

// CheckHealth implements HealthChecker
func (khc *KubernetesHealthChecker) CheckHealth(ctx context.Context) ComponentHealth {
	if khc.k8sClient == nil {
		return ComponentHealth{
			Status:  HealthStatusUnhealthy,
			Message: "Kubernetes client is not initialized",
		}
	}

	// Bounded: this gates the readiness probe, so a hung API server must not
	// block it indefinitely (the pod would never report NotReady). See
	// k8s.ServerVersionWithin for why it does not call
	// Discovery().ServerVersion(), which takes no context.
	serverVersion, err := k8s.ServerVersionWithin(ctx, khc.k8sClient, 5*time.Second)
	if err != nil {
		msg := "Failed to connect to Kubernetes API: " + err.Error()
		if errors.Is(err, context.DeadlineExceeded) {
			msg = "Kubernetes API connectivity check timed out: " + err.Error()
		}
		return ComponentHealth{
			Status:  HealthStatusUnhealthy,
			Message: msg,
			Details: map[string]interface{}{
				"error": err.Error(),
			},
		}
	}

	return ComponentHealth{
		Status:  HealthStatusHealthy,
		Message: "Kubernetes connectivity is healthy",
		Details: map[string]interface{}{
			"server_version": serverVersion.String(),
			"major":          serverVersion.Major,
			"minor":          serverVersion.Minor,
		},
	}
}

// GetName implements HealthChecker
func (khc *KubernetesHealthChecker) GetName() string {
	return khc.name
}

// MemoryHealthChecker verifies memory usage. Degraded-only: see CheckHealth.
type MemoryHealthChecker struct {
	name              string
	warningThreshold  int64 // in bytes
	criticalThreshold int64 // in bytes
	cgroup            cgroupFiles
}

// NewMemoryHealthChecker creates a new health checker for memory
func NewMemoryHealthChecker(warningThresholdMB, criticalThresholdMB int64) *MemoryHealthChecker {
	return &MemoryHealthChecker{
		name:              "memory_usage",
		cgroup:            defaultCgroupFiles(),
		warningThreshold:  warningThresholdMB * 1024 * 1024, // Convert MB to bytes
		criticalThreshold: criticalThresholdMB * 1024 * 1024,
	}
}

// cgroupFiles identifies the memory accounting files for one checker.
type cgroupFiles struct {
	memoryCurrentV2 string
	memoryStatV2    string
	usageInBytesV1  string
	memoryStatV1    string
}

func defaultCgroupFiles() cgroupFiles {
	return cgroupFiles{
		memoryCurrentV2: "/sys/fs/cgroup/memory.current",
		memoryStatV2:    "/sys/fs/cgroup/memory.stat",
		usageInBytesV1:  "/sys/fs/cgroup/memory/memory.usage_in_bytes",
		memoryStatV1:    "/sys/fs/cgroup/memory/memory.stat",
	}
}

// cgroupMemoryUsage reads the container's working-set memory from the cgroup
// filesystem (v2 then v1). It subtracts reclaimable page cache (inactive_file),
// which the kernel drops before OOM — counting it would flap readiness on
// IO-heavy scans (librados/log reads) even though no OOM is imminent. Returns 0
// when unavailable (non-container runs).
func cgroupMemoryUsage(paths cgroupFiles) int64 {
	if v, ok := readInt(paths.memoryCurrentV2); ok { // cgroup v2
		return v - cgroupStatField(paths.memoryStatV2, "inactive_file")
	}
	if v, ok := readInt(paths.usageInBytesV1); ok { // cgroup v1
		return v - cgroupStatField(paths.memoryStatV1, "total_inactive_file")
	}
	return 0
}

// readInt reads a single integer from a cgroup file.
func readInt(path string) (int64, bool) {
	b, err := os.ReadFile(path)
	if err != nil {
		return 0, false
	}
	v, err := strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64)
	if err != nil {
		return 0, false
	}
	return v, true
}

// cgroupStatField returns a named field from a cgroup memory.stat file, or 0 if
// absent/unreadable (in which case usage is simply not adjusted).
func cgroupStatField(path, field string) int64 {
	b, err := os.ReadFile(path)
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(b), "\n") {
		if f := strings.Fields(line); len(f) == 2 && f[0] == field {
			if v, err := strconv.ParseInt(f[1], 10, 64); err == nil {
				return v
			}
		}
	}
	return 0
}

// CheckHealth implements HealthChecker
func (mhc *MemoryHealthChecker) CheckHealth(ctx context.Context) ComponentHealth {
	// Prefer the cgroup's view: it includes CGO allocations (librados buffers,
	// messenger threads), which are invisible to runtime.MemStats — the
	// Go-heap-only reading kept saying "healthy" all the way into an OOMKill.
	heap := readGoHeap()

	currentUsage := cgroupMemoryUsage(mhc.cgroup)
	if currentUsage == 0 {
		currentUsage = int64(heap.allocBytes)
	}

	status := HealthStatusHealthy
	message := "Memory usage is within normal limits"

	// Degraded even above the critical threshold: memory pressure never takes
	// readiness away (the kubelet restarts nothing on readiness, and an OOM
	// kill restarts the pod anyway); it only annotates /health.
	if currentUsage > mhc.criticalThreshold {
		status = HealthStatusDegraded
		message = "Memory usage is critically high"
	} else if currentUsage > mhc.warningThreshold {
		status = HealthStatusDegraded
		message = "Memory usage is elevated"
	}

	return ComponentHealth{
		Status:  status,
		Message: message,
		Details: map[string]interface{}{
			"current_usage_mb":      float64(currentUsage) / 1024 / 1024,
			"go_heap_alloc_mb":      float64(heap.allocBytes) / 1024 / 1024,
			"warning_threshold_mb":  float64(mhc.warningThreshold) / 1024 / 1024,
			"critical_threshold_mb": float64(mhc.criticalThreshold) / 1024 / 1024,
			"heap_objects":          heap.objects,
			"gc_cycles":             heap.gcCycles,
		},
	}
}

// goHeapMetrics are the runtime/metrics equivalents of MemStats.Alloc,
// HeapObjects and NumGC. Reading them does not stop the world, unlike
// runtime.ReadMemStats on every health tick.
var goHeapMetrics = [...]string{
	"/memory/classes/heap/objects:bytes",
	"/gc/heap/objects:objects",
	"/gc/cycles/total:gc-cycles",
}

type goHeap struct{ allocBytes, objects, gcCycles uint64 }

func readGoHeap() goHeap {
	samples := make([]rtmetrics.Sample, len(goHeapMetrics))
	for i, name := range goHeapMetrics {
		samples[i].Name = name
	}
	rtmetrics.Read(samples)
	value := func(i int) uint64 {
		if samples[i].Value.Kind() == rtmetrics.KindUint64 {
			return samples[i].Value.Uint64()
		}
		return 0
	}
	return goHeap{allocBytes: value(0), objects: value(1), gcCycles: value(2)}
}

// GetName implements HealthChecker
func (mhc *MemoryHealthChecker) GetName() string {
	return mhc.name
}

// GoroutineHealthChecker verifies the number of goroutines. Degraded-only:
// see CheckHealth.
type GoroutineHealthChecker struct {
	name              string
	warningThreshold  int
	criticalThreshold int
	// count reads the live goroutine count; a test seam.
	count func() int
}

// NewGoroutineHealthChecker creates a new health checker for goroutines
func NewGoroutineHealthChecker(warningThreshold, criticalThreshold int) *GoroutineHealthChecker {
	return &GoroutineHealthChecker{
		name:              "goroutine_count",
		warningThreshold:  warningThreshold,
		criticalThreshold: criticalThreshold,
		count:             runtime.NumGoroutine,
	}
}

// CheckHealth implements HealthChecker
func (ghc *GoroutineHealthChecker) CheckHealth(ctx context.Context) ComponentHealth {
	currentCount := ghc.count()

	status := HealthStatusHealthy
	message := "Goroutine count is within normal limits"

	// Degraded even above the critical threshold: the count grows with the
	// nodes the embedded scraper reaches (a scrape loop and a kubelet
	// connection per node and job), so a working agent on a large cluster
	// crosses any fixed threshold. It never takes readiness away.
	if currentCount > ghc.criticalThreshold {
		status = HealthStatusDegraded
		message = "Goroutine count is critically high"
	} else if currentCount > ghc.warningThreshold {
		status = HealthStatusDegraded
		message = "Goroutine count is elevated"
	}

	return ComponentHealth{
		Status:  status,
		Message: message,
		Details: map[string]interface{}{
			"current_count":      currentCount,
			"warning_threshold":  ghc.warningThreshold,
			"critical_threshold": ghc.criticalThreshold,
		},
	}
}

// GetName implements HealthChecker
func (ghc *GoroutineHealthChecker) GetName() string {
	return ghc.name
}
