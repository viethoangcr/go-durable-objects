# Running on Azure

For a Go service that embeds `godo`, runs on Azure and stores its actors in Azure Blob
Storage: how to log in without a long-lived key, and which services and account
settings fit.

> **Tested only on emulators.** The Azure client is tested against the Azurite
> emulator and fake servers. It was never run against a real Azure account, and
> neither was the login code below. "Untested" in the tables means `godo` never ran
> there.

## Log in with a Microsoft identity

`godo` does not import Microsoft's login library. Your service adds
[`azidentity`](https://pkg.go.dev/github.com/Azure/azure-sdk-for-go/sdk/azidentity)
and connects it to the `Token` hook of
[`durable.AzureBlobConfig`](https://pkg.go.dev/github.com/viethoangcr/go-durable-objects/durable#AzureBlobConfig):

```go
import (
	"context"
	"log/slog"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"github.com/viethoangcr/go-durable-objects"
	"github.com/viethoangcr/go-durable-objects/durable"
)

func useAzure(cfg *godo.Config) error {
	cred, err := azidentity.NewDefaultAzureCredential(nil)
	if err != nil {
		return err
	}
	cfg.Storage.Store = durable.AzureBlobConfig{
		Account:   "myaccount",
		Container: "actors",
		Prefix:    "orders/v1/", // direct struct config must include v1/ with a trailing slash (exclusive per cluster)
		Token: func(ctx context.Context) (string, time.Time, error) {
			t, err := cred.GetToken(ctx, policy.TokenRequestOptions{
				Scopes: []string{"https://storage.azure.com/.default"},
			})
			if err != nil {
				slog.Error("azure storage login failed", "err", err)
			}
			return t.Token, t.ExpiresOn, err
		},
	}
	return nil
}
```

Give the identity the
[Storage Blob Data Contributor](https://learn.microsoft.com/en-us/azure/role-based-access-control/built-in-roles/storage#storage-blob-data-contributor)
role on the container before the first start. Azure caches managed identity tokens for
about 24 hours, so a role granted later can take that long to work.
`DefaultAzureCredential` then uses one of these identities:

| Where it runs | Identity |
| --- | --- |
| AKS | [Workload Identity](https://learn.microsoft.com/en-us/azure/aks/workload-identity-overview) |
| Container Apps | [Managed identity](https://learn.microsoft.com/en-us/azure/container-apps/managed-identity) |
| App Service | [Managed identity](https://learn.microsoft.com/en-us/azure/app-service/overview-managed-identity) |
| Virtual machines | Managed identity |
| Your laptop | The Azure CLI, after `az login` |

For a user-assigned managed identity on Container Apps, App Service or a virtual machine,
set `AZURE_CLIENT_ID` to its client ID. Otherwise Container Apps and App Service use the
system-assigned identity, which may not exist.

In production, set `AZURE_TOKEN_CREDENTIALS=prod` to
[skip developer logins](https://learn.microsoft.com/en-us/azure/developer/go/sdk/authentication/credential-chains).

The `godo` server and `doctl` do not have this hook. They take a key or a fixed token
from the [environment](storage.md#provider-setup). Note that `AZURE_STORAGE_TOKEN`
is never refreshed, so short-lived Entra ID tokens will expire and fence a
long-running server.

### When a token cannot be refreshed

`godo` keeps the token in memory and calls the hook again in the background during the
token's last 5 minutes, at most once every 30 seconds.

- **At startup,** `godo` waits up to 30 seconds for the first token, then returns the
  error without trying again.
- **While the current token is valid,** a slow or failing hook changes nothing, and
  `godo` does not report the failure. Log errors in your hook, as above, to notice them
  early.
- **After it expires,** requests fail before they are sent, and callers get
  "unavailable". `godo` tries the hook again on the next request, at most once a second.
  If this lasts, the node loses its [lease](storage.md#ownership-commits--deletion), as in any storage
  outage, and `godo.App` [`Run` or `Wait`](embedding.md#lifecycle--shutdown) returns `durable.ErrFenced`. Restart the process then.
- **The hook must return when its context ends,** after 30 seconds. `godo` never calls
  it twice at once, so a hook that hangs also blocks later refreshes.
- **A 401 from Azure is not retried** with a new token. The request fails.

Never put the token in the error your hook returns: that error can reach your logs.

## Choose where to run it

`godo` needs strongly consistent conditional writes from storage. With more than one
replica, each replica also needs a direct connection to every other one.

| Service | One replica | Several replicas |
| --- | --- | --- |
| AKS | Yes, but untested on AKS itself | Yes, but untested on AKS itself. It is the same setup as our [kind suites](testing.md) |
| Container Apps | Should work, untested | **No.** [All traffic between apps goes through its proxy](https://learn.microsoft.com/en-us/azure/container-apps/connect-apps), and we found no documented way to reach one replica |
| App Service | Should work, untested | Unproven. It has [private ports](https://learn.microsoft.com/en-us/azure/app-service/overview-vnet-integration) between instances, with virtual network integration, but `godo` was never tested on them |
| Virtual machines | Should work, untested | Should work if they can reach each other's peer mTLS port (`:7000` by default), untested |

- **One replica:** leave `Config.Cluster` unset and limit the service to one instance.
  During a deployment, requests to the new instance fail as unavailable until the old one
  has released its actors. After a crash, they fail until the new instance has watched the
  old lease for a full lease time, 20 seconds by default, starting at its first request.
- **Several replicas:** set [`Config.Cluster`](embedding.md#reusable-application-lifecycle-root-package-godo)
  on each one. `AdvertiseAddr` must be an address of that replica itself, not of a load
  balancer. On AKS, start from the [Kubernetes guide](kubernetes.md#multiple-replicas).

## Set up the storage account

| Setting | Use | Why |
| --- | --- | --- |
| Account type | Standard general-purpose v2, **without** [hierarchical namespace](https://learn.microsoft.com/en-us/azure/storage/blobs/data-lake-storage-namespace) | The client is written for this type. We found no Microsoft page that confirms conditional writes with a hierarchical namespace |
| [Default access tier](https://learn.microsoft.com/en-us/azure/storage/blobs/access-tiers-overview) | Hot | `godo` does not set a tier. Cool and Cold charge more per write and bill at least 30 or 90 days, but `godo` replaces or deletes most blobs sooner |
| [Redundancy](https://learn.microsoft.com/en-us/azure/storage/common/storage-redundancy) | ZRS or LRS | Geo-redundant copies are asynchronous, so an [unplanned failover](https://learn.microsoft.com/en-us/azure/storage/common/storage-disaster-recovery-guidance) can lose writes that `godo` already confirmed |
| [Blob versioning](https://learn.microsoft.com/en-us/azure/storage/blobs/versioning-overview) and [soft delete](https://learn.microsoft.com/en-us/azure/storage/blobs/soft-delete-blob-overview) | Off | Each overwrite is kept and billed. Heartbeats alone overwrite a blob about 26,000 times a day per replica |
| Lifecycle rules | None on the `godo` prefix | Deleting its records can break ownership or recovery |

Versioning and soft delete apply to the whole account, so use a separate account if other
data needs them. Without them you need your own backups.
