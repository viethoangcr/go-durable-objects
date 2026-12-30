# Deploy starter-app on Docker Swarm

Three clustered servers and two upstreams. [`deploy/README.md`](../README.md) covers
building the images, the peer certificate, recovery and the export drill, which are
the same as on Kubernetes.

Use at least three nodes that can pull from your registry. Three of them should be
managers, so that the Swarm itself survives losing one.

## Configure

Edit `stack.yaml`: the two `image` names, `BUCKET_URL`, replicas and memory. Add
tuning variables under the server's `environment`.

Make the peer certificate with the commands in
[`deploy/README.md`](../README.md#configure), but leave out the last two, `kubectl` and
`rm`. They leave the files in `$dir`.

Create the secrets on a manager. `storage.env` is read by a shell, so put every value
in single quotes:

```sh
cat > storage.env <<'EOF'
AWS_REGION='...'
AWS_ACCESS_KEY_ID='...'
AWS_SECRET_ACCESS_KEY='...'
EOF
docker secret create starter-app-storage-1 storage.env
printf '%s' '{"<token>":"<tenant>"}' | docker secret create starter-app-api-tokens-1 -
docker secret create starter-app-peer-ca-1 $dir/ca.crt
docker secret create starter-app-peer-cert-1 $dir/tls.crt
docker secret create starter-app-peer-key-1 $dir/tls.key
rm storage.env
# Back up $dir/ca.key safely, then:
rm -rf "$dir"
```

`R2_*` or `AZURE_STORAGE_*` credentials work too. Never put credentials under
`environment`: `docker service inspect` shows them.

A secret cannot be changed. To rotate one, create it as `-2`, change its `name` in
`stack.yaml` and deploy again.

## Deploy and upgrade

```sh
docker stack deploy --with-registry-auth --detach=false -c stack.yaml starter-app
docker stack ps starter-app
```

Port 8081 opens on **every** node, without TLS, and Docker's rules can bypass a host
firewall such as `ufw`. Block it from outside and put a TLS proxy in front of it. The
server accepts every call without authentication: do not publish its ports or attach
other services to its network.

To upgrade, change the **server** tag, deploy, and wait until
`docker service inspect starter-app_server --format '{{.UpdateStatus.State}}'` prints
`completed` and `docker service ps starter-app_server --filter desired-state=shutdown`
lists no task that is still `Running`: old servers serve until they have drained. Then
change the **upstream** tag and deploy again. Roll back in the reverse order, within the
[limits that migrations set](../README.md#upgrade-and-roll-back).

A failed server update pauses instead of rolling back, because older servers cannot
open an actor that a new migration has changed.

## Keep in mind

- **One network for the server.** It advertises the address from `hostname -i`. With a
  second network there are two, and it stops with `invalid POD_IP`.
- **Uneven placement.** An update can leave two servers on one node, and Swarm does
  not move them. Check `docker stack ps starter-app`;
  `docker service update --force starter-app_server` places them again.
- **No shared cache volume.** Servers keep working copies in the container. Replicas
  that share a `CACHE_DIR` volume delete each other's files.
- **Quiet connections.** Swarm's load balancer drops a connection that is idle for
  about 15 minutes. The Go client pings streams every 15 seconds; other WebSocket
  clients must send their own pings.
- **Metrics.** Port 7001 is not published. Add Prometheus to this stack's `backend`
  network and discover the servers with the DNS name `tasks.server`.
