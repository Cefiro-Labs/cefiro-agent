package checker

import (
	"context"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/k8s/k8stest"

	authorizationv1 "k8s.io/api/authorization/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/kubernetes/fake"
	authv1 "k8s.io/client-go/kubernetes/typed/authorization/v1"
	k8stesting "k8s.io/client-go/testing"
)

// versionDiscovery is the discovery of the clientset production builds, its
// requests served by handler (k8stest); reads counts them.
func versionDiscovery(t *testing.T, handler http.HandlerFunc) (discovery.DiscoveryInterfaces, *atomic.Int32) {
	t.Helper()
	reads := &atomic.Int32{}
	cs := k8stest.NewClientset(t, func(w http.ResponseWriter, r *http.Request) {
		reads.Add(1)
		handler(w, r)
	})
	return cs.Discovery(), reads
}

// failVersion answers every request with a server error carrying message.
func failVersion(message string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, message, http.StatusInternalServerError)
	}
}

// ssarClient is the package's one SelfSubjectAccessReview fake: a client-go
// fake clientset whose reviews answer fills in (Status.Allowed and
// Status.Reason). An error from answer is a review that could not be
// performed.
func ssarClient(answer func(*authorizationv1.SelfSubjectAccessReview) error) *fake.Clientset {
	client := fake.NewClientset()
	client.PrependReactor("create", "selfsubjectaccessreviews", func(action k8stesting.Action) (bool, runtime.Object, error) {
		review := action.(k8stesting.CreateAction).GetObject().(*authorizationv1.SelfSubjectAccessReview)
		if err := answer(review); err != nil {
			return true, nil, err
		}
		return true, review, nil
	})
	return client
}

// allowAll answers every review with allowed.
func allowAll(allowed bool) func(*authorizationv1.SelfSubjectAccessReview) error {
	return func(review *authorizationv1.SelfSubjectAccessReview) error {
		review.Status.Allowed = allowed
		return nil
	}
}

// denyWith denies every review with reason.
func denyWith(reason string) func(*authorizationv1.SelfSubjectAccessReview) error {
	return func(review *authorizationv1.SelfSubjectAccessReview) error {
		review.Status.Allowed, review.Status.Reason = false, reason
		return nil
	}
}

// failWith answers every review with err.
func failWith(err error) func(*authorizationv1.SelfSubjectAccessReview) error {
	return func(*authorizationv1.SelfSubjectAccessReview) error { return err }
}

// fakeK8sClient is the Checker's Kubernetes client: discovery d and
// authorization a, usually ssarClient(...).AuthorizationV1().
type fakeK8sClient struct {
	d discovery.DiscoveryInterfaces
	a authv1.AuthorizationV1Interface
}

func (f *fakeK8sClient) Discovery() discovery.DiscoveryInterfaces { return f.d }

func (f *fakeK8sClient) AuthorizationV1() authv1.AuthorizationV1Interface { return f.a }

// fakeTM is the package's one token manager fake.
type fakeTM struct {
	token string
	err   error
}

func (f *fakeTM) GetToken(ctx context.Context) (string, error) { return f.token, f.err }
