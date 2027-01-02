# Deploy starter-app

## Choose a mode

| Mode | State | When a server stops |
| --- | --- | --- |
| Local (`-local`) | Memory only | **Everything is lost** |
| Single (`deploy/single`) | Object storage | Unavailable until the replacement starts. After a crash, also until the old lease ends (`LEASE_TTL_S`, 20 seconds by default) |
| Clustered (`deploy/multi`) | Object storage | The other servers take over. After a crash, its actors wait for the old lease; the rest keep working |

Single and clustered are equally durable: a confirmed `RequireDurable` write is in
object storage before the reply. Clustering improves availability and capacity.

## Build the images

The server needs CGO and a C compiler, which the `Dockerfile` provides. godo is
tested on `linux/amd64` only. For `linux/arm64`, build on an arm64 machine and test
it yourself; cross-compiling needs a C cross-compiler. The upstream builds without CGO.

```sh
registry=registry.example.com tag=1
docker build --target server --build-arg VERSION=$tag -t $registry/starter-app-server:$tag .
docker build --target upstream -t $registry/starter-app-upstream:$tag .
docker push $registry/starter-app-server:$tag
docker push $registry/starter-app-upstream:$tag
```

During a rollout, actors move to the server with the highest `VERSION`. Semantic
versions (`v0.10.0` is above `v0.9.0`) and plain build numbers are compared as
versions. Any other tag is compared as text and ranks below them, so it must sort by
age, such as `20261226-01`. A commit hash does not. Do not mix schemes.

## Configure

Edit `kustomization.yaml` in `deploy/single` or `deploy/multi`:

| Setting | Where |
| --- | --- |
| Images and tags | `images` |
| Replicas of each service | `replicas`. Keep one server in `single` |
| Bucket and dedicated prefix, tuning variables | `configMapGenerator`. A change rolls the servers |
| CPU, memory and disk | `resources` in `backend/server.yaml` and `upstream/upstream.yaml` |

Keep the cache volume larger than the 7 GiB default of `DISK_HIGH_MIB`.

Create the Secrets in the same namespace. After changing one, run
`kubectl rollout restart` on the deployment that uses it.

```sh
# Storage credentials, for the server only. R2_* or AZURE_STORAGE_* work too.
kubectl create secret generic starter-app-storage \
  --from-literal=AWS_REGION=... --from-literal=AWS_ACCESS_KEY_ID=... --from-literal=AWS_SECRET_ACCESS_KEY=...

kubectl create secret generic starter-app-api --from-literal='API_TOKENS={"<token>":"<tenant>"}'
```

The credentials need to read, list, create and delete objects under the prefix.
Exempt the bucket from lifecycle expiration.

`deploy/multi` also needs a certificate for traffic between servers. Its DNS name
must be `godo-peers`, for client and server use, from a CA used for nothing else:

```sh
dir=$(mktemp -d)
openssl req -x509 -newkey rsa:2048 -nodes -days 3650 -subj /CN=starter-app-ca -keyout $dir/ca.key -out $dir/ca.crt
openssl req -newkey rsa:2048 -nodes -subj /CN=godo-peers -keyout $dir/tls.key -out $dir/tls.csr
printf 'subjectAltName=DNS:godo-peers\nextendedKeyUsage=serverAuth,clientAuth\n' > $dir/ext
openssl x509 -req -in $dir/tls.csr -CA $dir/ca.crt -CAkey $dir/ca.key -CAcreateserial -days 365 -extfile $dir/ext -out $dir/tls.crt
kubectl create secret generic starter-app-peer --from-file=$dir/ca.crt --from-file=$dir/tls.crt --from-file=$dir/tls.key
# Back up $dir/ca.key safely if you plan to rotate leaf certs, then:
rm -rf "$dir"
```

Set a reminder: an expired certificate stops the servers from reaching each
other. Pods reload these files from disk for every new peer connection, so
updating `tls.crt` and `tls.key` in the Secret (issued from the same CA) needs
no restart. Renew them before they expire, because Kubernetes can take a minute
or more to update mounted Secret files.

## Deploy

Kubernetes 1.30 or newer (the upstream manifest uses container `preStop.sleep`):

```sh
kubectl apply -k deploy/multi # or deploy/single
kubectl rollout status deployment/starter-app
kubectl rollout status deployment/starter-app-upstream
```

Point your Ingress or Gateway, with TLS, at the `starter-app-upstream` Service and
nothing else. The server accepts every call without authentication, so its Service
is internal (`http://starter-app:8080`) and the network policy admits only the
upstream on port 8080. **Check that your network plugin enforces policies.**
Metrics and readiness on port 7001 have no Service.

### Go from single to clustered

An unclustered server cannot share its prefix. Stop it completely first:

```sh
kubectl scale deployment/starter-app --replicas=0
kubectl wait --for=delete pod -l app=starter-app --timeout=90s
kubectl apply -k deploy/multi
```

Do the same in the other direction.

## Upgrade and roll back

1. Test the new release against data from the old one, as in
   `TestMigrationKeepsState`.
2. Change the **server** tag, apply, and wait for the rollout. Then wait until
   `kubectl get pods -l app=starter-app` lists no old pod: they serve until they
   have drained, after `rollout status` returns.
3. Then change the **upstream** tag, so that it never calls a method that no server
   has. Requests keep working through both steps when callers retry with the same key.

To roll back, reverse the order: upstream first, then server.

**Migrations limit the rollback.** Once an actor has written with a new migration,
older servers refuse to open it. If the release added a migration, fix forward with
a new release instead. An upgrade of godo can have a similar limit; see its release
notes. `kubectl rollout undo` does not change `kustomization.yaml`, so revert the
tag there too.

Do not add a `preStop` sleep to the server: when clustered it already waits
`15s` (`DrainCordonDelay`) for load balancers before draining (`50s`
`ShutdownTimeout`, inside `terminationGracePeriodSeconds: 100`), and an extra
sleep cuts into that budget.

## Logs and metrics

Both services write JSON logs to standard error. Alert on restarts of the server and
on `"level":"ERROR"`.

Scrape `/metrics` on port 7001 of every server pod. The network policy admits pods
labeled `app: prometheus` in this namespace; change it to match yours. Start with:

| Metric | Shows |
| --- | --- |
| `godo_operation_seconds` by `operation` and `outcome` | Latency and errors of calls, publications and lease renewals |
| `godo_rejections_total{reason="overloaded"}` | Work refused at a limit |
| `godo_resident_actors`, `godo_pending_bytes` | Load on each server |

For traces, set `Diagnostics.TracerProvider` in `cmd/server`. See
[observability](https://github.com/viethoangcr/go-durable-objects/blob/main/docs/guides/transports-and-auth.md#observability-per-runtime)
and [operations](https://github.com/viethoangcr/go-durable-objects/blob/main/docs/operations/operations.md#observe-and-recover).

## Recovery

- **A server is lost.** Do nothing: its replacement starts with an empty disk and
  loads each actor from storage on first use. Callers retry with the same key.
- **Servers are not ready.** Check access to storage, credentials and clocks. Never
  edit or delete objects under the prefix to free an actor.
- **Bad data.** Export the state as below and correct it with an ordinary operation.
  To be able to export past states too, set `PITR_WINDOW_DAYS` before you need it.
- **A deleted bucket or prefix** is not recoverable by godo. Keep separate backups.

### Export drill

Rehearse this before you need it. It reads storage only, so servers may be running
or stopped. With read credentials and `BUCKET_URL` in the environment:

```sh
CGO_ENABLED=1 go tool doctl export counter acme:visits -o visits.sqlite
sqlite3 visits.sqlite 'PRAGMA integrity_check; SELECT * FROM counter'
```

`go tool doctl` uses the godo version in `go.mod`. The arguments are the namespace
and the actor ID, here `{tenant}:{id}`. For `--at-time` and `--at-txid`, see
[export and retention](https://github.com/viethoangcr/go-durable-objects/blob/main/docs/guides/storage.md#offline-export-and-retention).

## Scale

Scale the upstream freely: it has no state and needs no sticky sessions. For the
servers, none of the following is required:

- **More servers.** Raise the count in `deploy/multi`. Actors that are in use stay
  where they are; new ones spread out. One busy actor never uses more than one server.
- **Autoscaling.** Remove the server from `replicas` and adapt
  [`hpa.yaml`](https://github.com/viethoangcr/go-durable-objects/blob/main/deploy/hpa.yaml).
  Remove servers one at a time, more slowly than the termination budget.
- **Affinity.** Any server can answer for any actor, sometimes with one extra hop. To
  avoid it, put a proxy that hashes `x-actor-key` in front of the servers, set
  `StickyRouting` in the upstream's client and `STICKY_LOCAL_PLACEMENT=1` on the
  servers. See
  [sticky routing](https://github.com/viethoangcr/go-durable-objects/blob/main/docs/guides/kubernetes.md#optional-actor-sticky-routing-rest-and-grpc).
- **Placement by zone or region** is
  [not available yet](https://github.com/viethoangcr/go-durable-objects/issues/38).
  `deploy/multi` spreads servers across nodes and prefers separate zones.
