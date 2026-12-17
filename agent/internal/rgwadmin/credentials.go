package rgwadmin

import (
	"context"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/resourcepolicy"
	api "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/rgwadmin"
)

// credentials are the admin user's keys, held by one operation only.
type credentials struct{ accessKey, secretKey string }

// readCredentials checks the live admin user CephObjectStoreUser of the store
// (criterion 10) and then reads the one Secret the read rule admits (criteria 8
// and 9). Nothing is cached: every operation reads again.
func (e *Executor) readCredentials(ctx context.Context, t target, mutation bool) (credentials, error) {
	userName := api.AdminUserName(t.store)
	items, err := e.kube.List(ctx, gvkStoreUser, e.agentNamespace, "metadata.name="+userName)
	if err != nil {
		return credentials{}, refuse(api.CodeCredentialsUnavailable, mutation)
	}
	var user *unstructured.Unstructured
	for i := range items {
		if items[i].GetName() == userName && items[i].GetNamespace() == e.agentNamespace {
			user = &items[i]
		}
	}
	if user == nil {
		return credentials{}, refuse(api.CodeCredentialsUnavailable, mutation)
	}
	store, _, _ := unstructured.NestedString(user.Object, "spec", "store")
	clusterNS, _, _ := unstructured.NestedString(user.Object, "spec", "clusterNamespace")
	if store != t.store || clusterNS != t.namespace {
		return credentials{}, refuse(api.CodeAdminUserMismatch, mutation)
	}
	name := api.AdminSecretName(t.store)
	if !resourcepolicy.CanReadAdminOpsSecret(e.agentNamespace, name, t.store, e.agentNamespace) {
		return credentials{}, refuse(api.CodeAdminUserMismatch, mutation)
	}
	data, err := e.kube.GetSecret(ctx, e.agentNamespace, name)
	if err != nil {
		return credentials{}, refuse(api.CodeCredentialsUnavailable, mutation)
	}
	creds := credentials{accessKey: string(data["AccessKey"]), secretKey: string(data["SecretKey"])}
	if creds.accessKey == "" || creds.secretKey == "" {
		return credentials{}, refuse(api.CodeCredentialsUnavailable, mutation)
	}
	return creds, nil
}
