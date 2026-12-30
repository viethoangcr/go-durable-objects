# Docker Compose and Swarm

Kubernetes is not required. The [starter application](starter.md) includes files for
both; `godo` itself needs only a container and a bucket.

| | Docker Compose | Docker Swarm | [Kubernetes](kubernetes.md) |
| --- | --- | --- | --- |
| Use it for | One server on one machine | A cluster without Kubernetes | A cluster with autoscaling and network policies |
| Servers | 1 | 3 or more | 1, or 3 or more |
| Upgrade | Short outage | Rolling | Rolling |
| A machine is lost | Down until you start it elsewhere | Other servers take over | Other servers take over |
| Files | [`compose.yaml`](../../examples/starter/template/compose.yaml) | [`deploy/swarm`](../../examples/starter/template/deploy/swarm/README.md) | [`deploy/multi`](../../examples/starter/template/deploy/README.md) |

All three are equally durable: state is in object storage, and the container's disk is
only a cache. After a crash, an actor waits for the old lease to expire
(`LEASE_TTL_S`, 20 seconds by default) before another server can open it.

## Compose

Set `BUCKET_URL` and the storage credentials in the shell or in an `.env` file that
only you can read, then:

```sh
docker compose up --build --wait
```

- **Keep one server.** Compose recreates all replicas of a service at the same time,
  so more of them do not avoid the outage during an upgrade. Use Swarm for that.
- **Never run two unclustered servers on one prefix,** on this machine or another.
- **Upgrades** are the same command. The server drains first, and callers that retry
  with the same idempotency key lose nothing.
- **Keep the memory limit.** Eviction under memory pressure is measured against it.
- **Upstream only.** The server has no authentication, so do not publish its ports.

## Swarm

Follow the [Swarm README](../../examples/starter/template/deploy/swarm/README.md) for
secrets, deployment, upgrades and its network rules. Compared with Kubernetes:

- The entrypoint sets `POD_IP` from the container's address, which turns on
  clustering, and loads storage credentials from a secret file.
- `order: start-first` with a 25-second delay replaces `maxSurge: 1` and
  `minReadySeconds`. Leave `max_replicas_per_node` unset, or the extra server may have
  no node to start on.
- Swarm replaces a container that stays unhealthy. That is safe here: `/ready` fails
  only during startup, shutdown or after the lease is lost.
- Keeping other services off the private overlay network replaces the `NetworkPolicy`.
  There is no autoscaler.

`./scripts/test-starter.sh swarm` checks this on three nodes: an upgrade under
constant writes, then the loss of a node.
