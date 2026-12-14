package k8s

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"k8s.io/apimachinery/pkg/version"
	"k8s.io/client-go/discovery"
)

// DiscoveryProvider is the sliver of a Kubernetes clientset ServerVersionWithin
// needs. Both kubernetes.Interface and the checker's narrow K8sClient satisfy it.
type DiscoveryProvider interface {
	Discovery() discovery.DiscoveryInterfaces
}

// ServerVersionWithin fetches the API server version, bounded by d.
//
// Discovery().ServerVersion() ignores context and the in-cluster rest.Config has
// no client-side timeout, so a server that accepts the TCP connection but never
// answers would hang the call forever. So the discovery client's REST client
// issues the very same GET /version with checkCtx: the HTTP request is
// cancelled at the deadline and nothing outlives the call. Every caller passes
// the clientset from kubernetes.NewForConfig, whose discovery is a
// *discovery.DiscoveryClient; any other discovery is refused, because its
// ServerVersion could only run without the deadline.
//
// On timeout the returned error IS ctx.Err() (context.DeadlineExceeded when the
// deadline fired, context.Canceled when the parent was cancelled), so callers
// distinguish the two with errors.Is.
func ServerVersionWithin(ctx context.Context, client DiscoveryProvider, d time.Duration) (*version.Info, error) {
	disc := client.Discovery()
	dc, ok := disc.(*discovery.DiscoveryClient)
	if !ok || dc.RESTClient() == nil {
		return nil, fmt.Errorf("server version: discovery %T has no REST client to bound the request with", disc)
	}
	checkCtx, cancel := context.WithTimeout(ctx, d)
	defer cancel()
	body, err := dc.RESTClient().Get().AbsPath("/version").Do(checkCtx).Raw()
	if err != nil {
		// Keep the documented contract: on timeout/cancel the error IS ctx.Err().
		if checkCtx.Err() != nil {
			return nil, checkCtx.Err()
		}
		return nil, err
	}
	var info version.Info
	if err := json.Unmarshal(body, &info); err != nil {
		return nil, fmt.Errorf("unable to parse the server version: %w", err)
	}
	return &info, nil
}
