# Plan: Azure Blob ready for production

**Date:** 2026-12-28
**Status:** PRs 1 and 2 merged 2026-12-28 (#144, #145). Open: the live test (waits for a real account) and the optional server login.
**Risk level:** Medium (PR 1 touches how unclear writes are retried; the rest only adds)
**Base:** `origin/main` at `22a790e`
**Issues:** [#70](https://github.com/viethoangcr/go-durable-objects/issues/70), [#67](https://github.com/viethoangcr/go-durable-objects/issues/67), [#125](https://github.com/viethoangcr/go-durable-objects/issues/125), [#78](https://github.com/viethoangcr/go-durable-objects/issues/78)

## Goal

Let a Go service on Azure embed `godo`, log in to Azure Blob Storage without a long-lived key,
stay correct when Azure throttles, and prove it against a real Azure account.

**Who it is for:** a work project whose stack already runs on Azure. The service embeds `godo` as a
library and owns its Azure login code; `godo` owns how it reads and writes storage.

| Step | What you get | Size | Needs from you |
| --- | --- | --- | --- |
| Issue updates | #67, #70 and #125 say what we decided | text only | approve the text at the end of this file |
| PR 1 | Azure and S3 throttling handled correctly | small, in the write path | review |
| PR 2 | Library accepts refreshing Azure tokens, plus an Azure guide | small, new public field | review |
| Live test | Proof and numbers from a real account | one session | a test storage account |
| Later, optional | The ready-made `godo` server logs in the same way | small | only if you deploy that server |

## Decisions to confirm

1. **Keep our own Azure client.** No Azure SDK in the library. Litestream's package cannot
   replace it: no conditional writes, LTX files only, and automatic retries of failed writes.
2. **Login goes through a small hook.** The library never imports Microsoft's login code.
   Your service connects `azidentity` to the hook in a few lines. It covers Workload Identity
   (AKS), managed identity (other services) and the Azure CLI (your laptop).
3. **S3 gets the same throttling fix in PR 1.** It has the same gap and shares the retry code.
4. **Your layer stops at login; it does not replace the storage client.** `durable.StoreConfig`
   cannot be implemented outside `godo` today. Opening it would make every app responsible for the
   conditional writes that keep two servers from owning one actor.
5. **PRs 1 and 2 land before v0.1.0.** The new function field means two `AzureBlobConfig` values can
   no longer be compared with `==`. Our release check counts that as a breaking change and rejects
   it in a patch release, so after v0.1.0 it would have to wait for v0.2.0.
6. **No provider packages now.** Splitting S3, R2 and Azure into their own packages breaks the
   API; decide it with the API review in #84, before v1.0.

## Azure services: what fits

`godo` needs two things from Azure: strongly consistent conditional writes, and, with more than one
replica, a direct connection from each replica to every other one.

| Where the service runs | One replica | Several replicas |
| --- | --- | --- |
| AKS | Yes | Yes. Same setup as our kind suites, but never run on AKS itself |
| Container Apps | Should work, untested | **No.** Microsoft says all traffic between apps goes through its proxy, and documents no way to reach one replica |
| App Service | Should work, untested | Unproven. It has private ports between instances, but `godo` was never tested on them |
| Virtual machines | Should work, untested | Should work if they can reach each other's peer port |

"One replica" means at most one is live. A new one waits for the old one to release its actors, or
up to the lease time (20 s by default) after a crash.

| Storage account setting | Use | Why |
| --- | --- | --- |
| Account type | Standard general-purpose v2, **without** hierarchical namespace | Our client targets this type. Microsoft's pages do not confirm conditional writes with a hierarchical namespace |
| Redundancy | ZRS, or LRS | Geo-redundant copies are asynchronous: an unplanned failover can lose writes that `godo` already confirmed |
| Blob versioning and soft delete | Off for this container's account | Each overwrite is kept and billed. Heartbeats alone overwrite about 26,000 times a day per replica |
| Lifecycle rules | None on the `godo` prefix | Deleting its records can break ownership or recovery |

Backups then need their own process, which is #77.

## Requirements

- **R1.** Azure `503` (any code) and `500 OperationTimedOut`, and S3/R2 `503`, count as
  throttling for reads, writes, lists and deletes. `429` keeps working as today.
- **R2.** A throttled write that may have been applied keeps `ErrOutcomeUnknown`. A caller
  never gets "overloaded", which means "not applied", for a write that may have landed.
- **R3.** Only reads, lists and deletes are retried inside an adapter. Writes are retried only
  by `store.PutIfSettled`, which reads the object back first.
- **R4.** Throttling waits add up to about 1 second per operation and stop when the context
  ends. A lease renewal has 3 to 4 seconds in total, so S3's 1 s and 2 s waits are too long here.
- **R5.** Tokens refresh before they expire, without delaying requests that have a valid token.
- **R6.** A failed refresh changes nothing while the current token is valid. Without a valid
  token, a request fails before it is sent and is not reported as an unclear write.
- **R7.** Tokens never appear in logs, errors, formatted configs or JSON.
- **R8.** `AZURE_STORAGE_KEY` and `AZURE_STORAGE_TOKEN` work exactly as today.
- **R9.** The root module never requires an Azure SDK module; a script checks it.

## Current state

```mermaid
flowchart LR
  S[cmd/godo or your app] --> C[AzureBlobConfig<br/>key or fixed token]
  C --> A[azblob client]
  A -->|"GET 503: throttled"| Z[(Azure Blob)]
  A -->|"PUT 503: unknown, fixed 50 ms wait"| Z
  A -->|"LIST, DELETE 503: plain error"| Z
```

- `internal/store/azblob/azblob.go`: the token is fixed in `New` and sent by `authorizeAt`.
  `Open` recognizes 429 and 503, `sendPut` only 429, `Walk` and `DeleteImmutable` neither.
  Nothing recognizes `500 OperationTimedOut`. The pool is 64 idle connections per host.
- `internal/store/s3api/client.go`: `Request` retries only 429 (waits 1 s, then 2 s).
- `internal/store/settle.go`: `PutIfSettled` reads back at once after an unclear write, then
  waits a fixed `ContentionPause` (50 ms on Azure), up to 3 retries.
- Azure documents `503 ServerBusy` and `500 OperationTimedOut` for throttling, not `429`, and
  says a timed-out operation may have succeeded.

## Target state

```mermaid
flowchart LR
  subgraph app[your service]
    I[azidentity] --> H[Token hook]
  end
  H --> C[AzureBlobConfig]
  K[key or fixed token] --> C
  C --> T[token cache<br/>background refresh]
  T --> A[azblob client]
  A -->|"read, list, delete: short retries"| Z[(Azure Blob)]
  P[PutIfSettled<br/>wait, read back, retry] --> A
```

## Interfaces

### Public: `durable.AzureBlobConfig` (PR 2)

```go
type AzureBlobConfig struct {
	Endpoint    string
	Account     string
	Container   string
	Prefix      string
	AccountKey  string
	BearerToken string
	// Token returns a Microsoft Entra ID token for Azure Storage and the time it
	// expires. The store caches the token, refreshes it in the background before it
	// expires, and never calls Token concurrently. It cannot be combined with
	// AccountKey or BearerToken.
	Token func(ctx context.Context) (token string, expires time.Time, err error) `json:"-"`
}
```

Combining `Token` with another credential, or setting none, fails when the store opens. An
empty token, a zero time or an expired token counts as a failed call.

### Internal

```go
// internal/store/store.go (PR 1). ThrottleWait returns the pause before retry
// attempt (from 0): 100, 200, 400 ms plus up to half as jitter.
func ThrottleWait(attempt int) time.Duration

// internal/store/s3api/client.go (PR 1). A 503 is retried only if idempotent is true.
func Request[T any](ctx context.Context, idempotent bool, send func() (*T, error)) (*T, error)

// internal/store/azblob/token.go (PR 2)
type tokenSource struct{ /* fetch, mutex, current token, expiry, last attempt, in-flight call */ }
func (s *tokenSource) get(ctx context.Context) (string, error)

// cmd/godo/azure.go (optional, later). withAzureLogin sets Token when an Azure config has no
// key and no token. It returns every other config unchanged.
func withAzureLogin(c durable.StoreConfig) (durable.StoreConfig, error)
```

---

## PR 1: `fix(store): handle Azure and S3 throttling`

**Goal:** throttling slows `godo` down but never makes it report a wrong result.

### Task 1.1: Recognize throttling in both adapters

**Files:** `internal/store/store.go`, `internal/store/azblob/azblob.go`, `internal/store/s3api/client.go`
**Test first:**
- `azblob_test.go`: a server that answers `503 ServerBusy` or `500 OperationTimedOut`. GET, LIST
  and DELETE succeed after two failures. A PUT is sent once and its error is both `ErrThrottled`
  and `ErrOutcomeUnknown`. A `500` with another code is not throttling.
- `s3api/client_test.go`: extend the existing `server503` case the same way.

- [ ] Add `ThrottleWait`.
- [ ] Azure: one `throttled(status, code)` check, used by `Open`, `sendPut`, `Walk` (per page) and
      `DeleteImmutable`. Retry up to 3 times, except in `sendPut`.
- [ ] Azure: in `sendPut`, join both errors for `503` and `500 OperationTimedOut`; `429` stays a
      definite rejection.
- [ ] S3: add `idempotent` to `Request`. The 429 waits do not change. `sendPut` joins both errors
      for `503`.
- [ ] Azure pool: `MaxIdleConns` 512 and `MaxIdleConnsPerHost` 256, as on S3.

**Verify:** `CGO_ENABLED=1 go test -race ./internal/store/...`

### Task 1.2: Back off between unclear writes

**Files:** `internal/store/settle.go`
**Test first:** `store_test.go`, on a fake clock: a write throttled twice settles after waits that
grow; an unclear write that was not throttled still reads back at once and keeps
`ContentionPause`; a canceled context ends the wait with `ErrOutcomeUnknown`.

- [ ] When the error is also `ErrThrottled`, wait `ThrottleWait(attempt)` **before** the readback,
      then retry without a second wait.

**Verify:** `CGO_ENABLED=1 go test -race ./internal/store/... ./durable`

### Task 1.3: Prove callers never see a wrong "overloaded"

**Files:** `durable/history_test.go`
**References:** `classify` in `durable/publisher.go`, `loopError` in `actor/gate.go`, the
`ErrThrottled` cases in `internal/cluster/router.go` and `stream.go`
**Test:** `TestManifestThrottleAfterUpload` already covers a clear rejection and an unclear write
followed by one. Add a third case: the manifest PUT is applied but returns both errors, and the
readback is throttled too. The call must return `ErrUnavailable`, not `ErrOverloaded`; a retry with
the same key returns the first result once. Removing the `ErrOutcomeUnknown` check from `classify` must fail this test.

- [ ] Add the case. Change product code only if it fails.
- [ ] `docs/guides/upgrading.md`: a throttled S3 or R2 read now answers "overloaded" instead of
      "unavailable", and throttled writes count as `throttled` in the store metrics.

**Verify:** `CGO_ENABLED=1 ./scripts/verify.sh`, `./scripts/test-integration.sh`, and the full kind
suites with the `full-ci` label

---

## PR 2: `feat(durable): refresh Azure storage tokens`

**Goal:** a library user can supply tokens that expire.

### Task 2.1: Token cache

**Files:** new `internal/store/azblob/token.go` and `token_test.go`
**Why a cache:** `azidentity` allows one `GetToken` call at a time, so calling the hook on every
request would hold up lease renewals while a new token is fetched.
**Test first**, on a fake clock: 100 first callers cause one fetch; close to expiry, callers get
the old token at once while one refresh runs; a failed refresh is retried after 30 seconds and
the old token is used until it expires, then callers get the error; a caller that gives up does
not cancel the fetch for others.

- [ ] Start a refresh from the request path when less than 5 minutes remain, at most one at a
      time and one per 30 seconds. These are the limits Microsoft's own client uses.
- [ ] Give each fetch its own 30-second limit, separate from the request's context. No permanent
      goroutine.

**Verify:** `CGO_ENABLED=1 go test -race ./internal/store/azblob`

### Task 2.2: Public field and wiring

**Files:** `durable/store_config.go`, `internal/store/azblob/azblob.go`, `config_test.go`,
`docs/guides/storage.md`, `docs/guides/embedding.md`
**Test first:** without a valid token, a PUT sends no request and its error is not
`ErrOutcomeUnknown`; `Token` with a key or fixed token is rejected; add `Token` to the `azure` case
of `TestConfigFormattingRedactsCredentials`.

- [ ] Add `Token` and pass it through `openStore` to `azblob.Config`.
- [ ] Get the token before the request is sent, so that failure stays separate from a lost reply.
- [ ] New guide `docs/guides/azure.md`: the two tables above, the role the identity needs (Storage
      Blob Data Contributor), the settings for each hosting option, and this login code:

      ```go
      cred, err := azidentity.NewDefaultAzureCredential(nil)
      if err != nil {
      	return err
      }
      cfg.Storage.Store = durable.AzureBlobConfig{
      	Account: "myaccount", Container: "actors", Prefix: "orders/v1/",
      	Token: func(ctx context.Context) (string, time.Time, error) {
      		t, err := cred.GetToken(ctx, policy.TokenRequestOptions{
      			Scopes: []string{"https://storage.azure.com/.default"},
      		})
      		return t.Token, t.ExpiresOn, err
      	},
      }
      ```

- [ ] Add `github.com/Azure/` and `github.com/AzureAD/` to the forbidden modules in
      `scripts/test-consumer.sh` (R9).

**Not included:** #67 also asks for a refresh and retry after a `401`. `azidentity` would return
the same cached token, so it would not help. A `401` stays a definite error.

**Verify:** `CGO_ENABLED=1 ./scripts/verify.sh`, `./scripts/test-consumer.sh`

---

## Optional, later: `feat(godo): log in to Azure with a Microsoft identity`

**Goal:** the ready-made `godo` server and image work on Azure without a storage key. An embedded
service does not need this, so it waits until someone deploys that server.

### Connect `azidentity`

**Files:** new `cmd/godo/azure.go` and `azure_test.go`, `cmd/godo/main.go`, `cmd/godo/go.mod`,
`.github/dependabot.yml`
**Test first:** `withAzureLogin` sets `Token` only for an Azure config without a key or token, and
leaves S3, R2 and Azure with a key unchanged.

- [ ] Use `azidentity.NewDefaultAzureCredential(nil)` with the scope
      `https://storage.azure.com/.default`.
- [ ] Call `withAzureLogin` in `serve`, right after `godo.ConfigFromEnv()`.
- [ ] Add an `azure-sdk` group to Dependabot.
- [ ] Record the change in server binary size in the PR.

Today this setup fails at startup with "expected Azure container and Shared Key or bearer token",
so no working deployment changes.

### Documentation

**Files:** `docs/guides/azure.md`, `docs/guides/kubernetes.md`, `internal/config/store.go` (setting
descriptions), `docs/reference/configuration.md`

- [ ] AKS: service account, pod label, federated credential, and the Storage Blob Data Contributor
      role on the container.
- [ ] Other Azure services: managed identity. Recommend `AZURE_TOKEN_CREDENTIALS=prod`, which
      skips developer logins.
- [ ] `doctl` stays in the root module, so it still needs a key or a short-lived token:
      `az account get-access-token --resource https://storage.azure.com/`.

**Verify:** `CGO_ENABLED=1 ./scripts/verify.sh`, `./scripts/test-consumer.sh`, image build

---

## Live test on a real Azure account

**Goal:** replace "tested on an emulator" with evidence. Runs after PR 2, before v0.1.0 if an
account is available. It never runs in CI.

**You provide:** a test storage account with one empty container, your login with the Storage Blob
Data Contributor role, and a spending limit. You run `az login` yourself; I never handle the key.
I show you the expected number of requests and cost before anything runs.

- [ ] Let `integration/azblob_test.go` use a real container when `GODO_AZURE_ACCOUNT`,
      `GODO_AZURE_CONTAINER` and `GODO_AZURE_TOKEN` are set, and run the existing suite there.
- [ ] Run a small service that embeds `godo` the way yours will, logged in through `azidentity`,
      past one token expiry (about 90 minutes) under light load: no failed requests and no lost
      lease. It stays out of the repository.
- [ ] Repeat a short run on the Azure service you will deploy to, if you can give access to one.
- [ ] Kill the service, start another, and check that every confirmed write is there.
- [ ] Measure p50, p95 and p99 for GET, PUT and LIST, cold restore time, and requests per 1,000
      writes and reads. Record region, date and what the numbers leave out in
      `docs/reference/performance-benchmarks.md`.
- [ ] Delete only the prefixes the test created, after showing you the list.

**This will not prove:** behavior under real throttling, because forcing it takes thousands of
requests per second; PR 1's injected faults cover it. Workload Identity itself also needs an AKS
cluster, so it stays unproven unless you have one to test on.

---

## Order

| Work | Depends on |
| --- | --- |
| PR 1 | nothing |
| PR 2 | nothing, but it edits the same file as PR 1, so it goes second |
| Live test | PRs 1 and 2, and your account |
| Server login (optional) | PR 2 |

**Before real work data depends on it**, two v0.1.0 items matter as much as this plan: #123 (test the
default settings under faults) and #124 (storage fixes). Also settle backups (#77), and event log
pruning (#73) if actors are long-lived.

Each PR follows the process of the last plan: one agent builds, a fresh one reviews, and the proof
goes in the PR. **Your admin override covered only that plan**, so I need a new decision on merging.

## Not in this plan

- **AWS login.** S3 has the same fixed-credential gap. It deserves its own issue with the same hook.
- **Provider packages** (rest of #125) and the **key layout** for very large buckets (#128).
- **Backups (#77) and node records (#126):** they apply to every provider.

## Open questions

1. **Which Azure service will run it, and with how many replicas?** Several replicas on Container
   Apps would need a different design.
2. Can you create a test storage account? A separate one from work data is best.
3. May I merge these PRs with the override after review and green CI, or do you want to approve
   each one?

---

## Issue updates

Posted on 2026-12-28.

**#70, comment:**
> Scope update. Azure documents `503 ServerBusy` and `500 OperationTimedOut` as its throttling
> signals, not `429`, so the fix targets those on GET, PUT, LIST and DELETE. Throttled PUTs keep
> `ErrOutcomeUnknown`. S3 and R2 get the same handling of `503`. The v1/v2 comparison is dropped
> because v1 was removed. The live latency and cost run stays in this issue.

**#67, comment:**
> Design update. The library gets only a `Token` hook on `durable.AzureBlobConfig`, with caching and
> background refresh. An app connects it to `azidentity`, which covers Workload Identity, managed
> identity and the Azure CLI, so there is no hand-written token exchange and no new dependency in the
> library. The `godo` server can do the same later; it is a separate module. `doctl` keeps using a key or a
> short-lived token. Retrying after a `401` is dropped: the credential would return the same token.

**#125, comment, and narrow the title to "give each storage provider its own package":**
> Narrowed. #67 covers Azure login without the SDK, so the public store interface, the separate
> modules and the official Azure client are dropped for now: they would be permanent public API
> without a user who needs them. What remains is one package per provider in the same module, so an
> app compiles only the provider it imports. That breaks the API, so decide it with #84 before v1.0.
