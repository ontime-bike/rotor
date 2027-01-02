# Load test

On local Kubernetes (Docker Desktop), `k8s.sh` installs the chart with an Azurite emulator as storage,
Prometheus (receiving the nodes' metrics over OTLP), Grafana and the consumers:

```sh
loadtest/k8s.sh up           # default scenario: each client seeds its own queue
loadtest/k8s.sh up 10m       # the ten-million-task scenario
loadtest/k8s.sh up mixed     # the mixed-queues scenario
loadtest/k8s.sh down
```

With `STORAGE=s3`, the nodes keep tasks and leases in S3 on a MinIO pod instead of Azurite. Run `down` before
changing the storage.

```sh
STORAGE=s3 loadtest/k8s.sh up
STORAGE=s3 loadtest/k8s.sh up 10m
STORAGE=s3 loadtest/k8s.sh up mixed
loadtest/k8s.sh down
```

With `CLUSTER_STORE=kubernetes`, partition ownership is kept in `Lease` objects in the namespace instead of in the
storage, which still holds the tasks. It combines with any storage, and `down` deletes the leases. Run `down` before
changing it too: a running cluster cannot change its lease store.

```sh
CLUSTER_STORE=kubernetes loadtest/k8s.sh up 10m                 # Azurite
CLUSTER_STORE=kubernetes STORAGE=s3 loadtest/k8s.sh up 10m      # MinIO
ROTOR_STORAGE_CONNECTION_STRING='...' CLUSTER_STORE=kubernetes loadtest/k8s.sh up 10m   # Azure Storage
kubectl --context docker-desktop -n rotor get leases -l rotor.io/cluster=rotor
loadtest/k8s.sh down
```

An Azure Storage account outlives `down`, and once used with `CLUSTER_STORE=kubernetes` its container no longer works
with blob leases: keep the setting, or empty the container.

MinIO keeps its objects in an emptyDir, so they are lost when its pod restarts. For a Helm install against AWS S3,
set `storage.provider=S3` and the `storage.s3.*` values of `deploy/helm/rotor/values.yaml`.

- Dashboard: http://localhost/d/rotor, Prometheus http://localhost/prometheus, gRPC localhost:8080 — all through an
  Envoy Gateway (plaintext locally, no allow-list)
- `SCALE` shrinks a scenario's task counts, `TASKS` the default scenario's, `CONTEXT` and `NAMESPACE` the cluster
- Azurite stores blobs on disk in an emptyDir (`AZURITE_IN_MEMORY=true` keeps them in memory instead — slower
  here, and all tasks are lost when its pod restarts). To switch scenarios, `down` first — queued tasks
  survive in Azurite until then.

The same Gateway exposes the storage, so that it can be inspected from the host:

- Azurite (default): blob endpoint `http://localhost:10000/rotor`. The connection string is the made-up one in
  `docker-compose.cluster.yml`, with `BlobEndpoint=http://localhost:10000/rotor;`.
- MinIO (`STORAGE=s3`): S3 API `http://localhost:9000`, console http://localhost:9001, user `rotor`, password
  `loadtest-minio-secret`.

Ports 9000, 9001 and 10000 must be free. This comes from `gateway.exposeLocalStorage`, which is off by default and
refused on a Gateway with TLS or a host name.

To run the clients against a Helm deployment on AKS instead, see the [load test
section](../deploy/README.md#load-test) of the deployment README.

## Docker Compose

The older Compose setup runs Rotor with a C# and a Java consumer, Prometheus and Grafana:

```sh
docker compose -f loadtest/docker-compose.yml up -d --build
docker compose -f loadtest/docker-compose.yml logs -f csharp-client java-client
docker compose -f loadtest/docker-compose.yml down -v   # -v also deletes the tasks
```

- Dashboard: http://localhost:3000/d/rotor
- Prometheus: http://localhost:9090
- Rotor: gRPC on `localhost:8080`, health on `localhost:8081/health/ready`

Each client creates its own queue and `TASKS` tasks in it, and then reschedules every task it receives. With the defaults
(10000 tasks per client, rescheduled 1-9 s ahead) the total is about 4000 tasks/s.

| Variable | Default | Meaning |
|---|---|---|
| `TASKS` | 10000 | Tasks per client |
| `QUEUE` | `CLIENT_NAME` | The client's queue (set on the client service in the Compose file) |
| `PAYLOAD_BYTES` | 256 | Size of the JSON payload, whose `iteration` and `updatedAt` change on every reschedule |
| `PREFETCH` | 2000 | Unacknowledged tasks per client |
| `PROCESSING_MS` | 5 | Simulated processing time per task |
| `RESCHEDULE_MIN_MS`, `RESCHEDULE_MAX_MS` | 1000, 9000 | How far ahead tasks are rescheduled |
| `PAST_RATIO` | 0.02 | Share rescheduled up to 1 s in the past |
| `ROTOR_STORAGE` | FileSystem | `FileSystem` or `Memory` |
| `ROTOR_DURABILITY` | CommitWindow | `None`, `Immediate` or `CommitWindow` |
| `ROTOR_CLIENT_TOKEN` | none | Bearer token clients must send |

For example: `TASKS=50000 ROTOR_DURABILITY=Immediate docker compose -f loadtest/docker-compose.yml up -d`.

Tasks rescheduled into the past count their distance to now as dispatch lag, so they show up in its high percentiles.

## Ten million tasks

Here the tasks and their consumers are set up separately. `docker-compose.10m.yml` turns the clients into
consumers, which only reschedule tasks, and `scenarios/10m.sh` adds the tasks with the command-line tool.

| Queues | Tasks each | Period | Consumer | Executions/s |
| --- | --- | --- | --- | --- |
| `hourly-8m` | 8,000,000 | 1 hour | `csharp-client` | ~2,222 |
| `hourly-20k` | 20,000 | 1 hour | `csharp-client` | ~6 |
| `every-5m-01` to `every-5m-10` | 200,000 | 5 minutes | `java-client` | ~6,667 in total |

Stop the other setups first, as they use the same ports. To try it at 1% of the size, on Linux, macOS or WSL:

```sh
docker compose -f loadtest/docker-compose.yml -f loadtest/docker-compose.10m.yml up -d --build
SCALE=0.01 loadtest/scenarios/10m.sh
docker compose -f loadtest/docker-compose.yml -f loadtest/docker-compose.10m.yml logs -f csharp-client java-client
docker compose -f loadtest/docker-compose.yml -f loadtest/docker-compose.10m.yml down -v
```

Leave out `SCALE` for the full size. The rate scales with it.

The script spreads each queue's first runs over its period, so the load is even once seeding ends. Running it again
leaves existing tasks as they are; use `down -v` first to change the size. It also reads `PAYLOAD_BYTES`,
`SEED_CONCURRENCY` and `ROTOR_CLIENT_TOKEN`.

A consumer takes its queues and periods from `SUBSCRIPTIONS`, as `queue:period` pairs separated by commas, with a
period such as `30s`, `5m` or `1h`. It then adds no tasks. Runs missed while the server or consumer was away are
skipped, not replayed. `PREFETCH` applies to each queue; the Java consumer's is `JAVA_PREFETCH`, 200 by default.

## Ten million tasks on the cluster

`docker-compose.cluster.10m.yml` sets up the same consumers on the [cluster](#cluster-behind-a-load-balancer),
and `CLUSTER=1` makes the script add the tasks through Envoy. Stop the other setups first.

```sh
docker compose -f loadtest/docker-compose.cluster.yml -f loadtest/docker-compose.cluster.10m.yml up -d --build
CLUSTER=1 SCALE=0.01 loadtest/scenarios/10m.sh
docker compose -f loadtest/docker-compose.cluster.yml -f loadtest/docker-compose.cluster.10m.yml logs -f csharp-client java-client
docker compose -f loadtest/docker-compose.cluster.yml -f loadtest/docker-compose.cluster.10m.yml down -v
```

Leave out `SCALE` for the full size. The nodes and clients use the token `loadtest-client-token`; to change it, set
`ROTOR_CLIENT_TOKEN` for both Compose and the script. With the command-line tool on its own, use the network
`rotor-loadtest-cluster-10m_default`, the address `http://envoy:8080` and that token (`ROTOR_TOKEN`).

The cluster scenario has only been run at 1%. The [sizing](#sizing) figures are for one node: a full run here also
runs the nodes, Azurite and Envoy on the same machine, so expect it to need more.

## S3 and MinIO

`docker-compose.cluster.s3.yml` puts the cluster's storage and leases on S3, served by MinIO, instead of Azurite.
Stop the other setups first and run `down -v` before switching between Azurite and S3, as both use one project name.

```sh
# Default scenario
docker compose -f loadtest/docker-compose.cluster.yml -f loadtest/docker-compose.cluster.s3.yml up -d --build
docker compose -f loadtest/docker-compose.cluster.yml -f loadtest/docker-compose.cluster.s3.yml logs -f csharp-client java-client
docker compose -f loadtest/docker-compose.cluster.yml -f loadtest/docker-compose.cluster.s3.yml down -v

# Ten million tasks (SCALE=0.01 for 1%; leave it out for the full size)
docker compose -f loadtest/docker-compose.cluster.yml -f loadtest/docker-compose.cluster.s3.yml -f loadtest/docker-compose.cluster.10m.yml up -d --build
CLUSTER=1 SCALE=0.01 loadtest/scenarios/10m.sh
docker compose -f loadtest/docker-compose.cluster.yml -f loadtest/docker-compose.cluster.s3.yml -f loadtest/docker-compose.cluster.10m.yml down -v
```

Every flush is an object of its own, so the log takes far more disk than on Azurite: a few minutes of the default
scenario left 0.8 GB in MinIO. The ten-million-task overlay snapshots only every 10 minutes, and the full size may
need tens of GB (estimated, not measured). `ROTOR_FLUSH_INTERVAL_MS` (20) trades latency for fewer objects.

The MinIO console is at http://localhost:9001, user `rotor`, password `loadtest-minio-secret`.

To use AWS S3 instead, export these before `up`. The empty values select AWS's endpoint and its default credential
chain; in containers that usually means setting keys:

```sh
export ROTOR_S3_SERVICE_URL= ROTOR_S3_FORCE_PATH_STYLE=false
export ROTOR_S3_BUCKET=<bucket> ROTOR_S3_REGION=<region>
export ROTOR_S3_ACCESS_KEY=<key id> ROTOR_S3_SECRET_KEY=<secret>
```

AWS bills every request, and a busy cluster writes up to one object per partition every 20 ms. MinIO still starts,
unused. This path has not been run against AWS.

## Command-line tool

`src/Rotor.Cli` manages queues and adds tasks, for use in scripts:

```sh
dotnet run --project src/Rotor.Cli -c Release -- help
dotnet run --project src/Rotor.Cli -c Release -- seed --create-queue --queue jobs --tasks 1000 --spread 5m
```

Without the .NET SDK, build `loadtest/Dockerfile.cli` and run it on the Compose network:

```sh
docker build -t rotor-cli -f loadtest/Dockerfile.cli .
docker run --rm --network rotor-loadtest_default -e ROTOR_ADDRESS=http://rotor:8080 rotor-cli list-queues
```

The commands are `create-queue`, `delete-queue`, `list-queues` and `seed`. It does not take TLS certificates.

### Sizing

Measured over 13 minutes at full size on one 8-core, 31 GB machine running the server, both clients, Prometheus
and Grafana, with 256-byte payloads and the default `FileSystem` storage and `CommitWindow` durability:

- The script seeded all queues in 44 seconds, and each queue then held its target rate on average.
- The server used about 2 cores and 7 GiB of memory, rising to 13 GiB with the first snapshot. Give Docker at
  least 16 GB.
- `/data` peaked at about 4 GB. Allow at least 10 GB of disk, more for larger payloads.
- A restart of the server was ready again in under 30 seconds.

A snapshot rewrites every task of a partition while that partition waits, so the scenario takes them every
10 minutes or 500,000 operations (`SNAPSHOT_INTERVAL_SECONDS`, `SNAPSHOT_INTERVAL_OPS`) instead of every minute
or 50,000. Longer intervals mean more log to replay after a restart. The rates dipped briefly around the first
snapshot. The scenario keeps the default of 64 partitions, about 156,000 tasks each. The partition count was not
tuned.

## Cluster behind a load balancer

`docker-compose.cluster.yml` runs replicas of one `rotor` service in `Distributed` mode on shared Azurite storage, three
by default, with Envoy in front. Both clients connect only through Envoy. It uses the same host ports as the single-node setup, so stop that first.

```sh
docker compose -f loadtest/docker-compose.cluster.yml up -d --build
docker compose -f loadtest/docker-compose.cluster.yml logs -f csharp-client java-client
docker compose -f loadtest/docker-compose.cluster.yml down -v
```

Set `ROTOR_REPLICAS` for another number of nodes, or change it on a running cluster. Add the 10 million overlay's `-f`
to these commands if it is in use.

```sh
ROTOR_REPLICAS=5 docker compose -f loadtest/docker-compose.cluster.yml up -d --build
docker compose -f loadtest/docker-compose.cluster.yml up -d --no-recreate --scale rotor=5
```

A later `up` without `--scale` goes back to `ROTOR_REPLICAS`. Partitions are rebalanced over the new nodes, but
consumers stay on the node they are connected to until their stream ends.

- gRPC through Envoy: `localhost:8080`; Envoy admin and node health: http://localhost:9901/clusters
- Dashboard and Prometheus as above

The client variables above and `ROTOR_DURABILITY` (`Immediate` or `CommitWindow`) apply; `ROTOR_STORAGE` does not.
Clients and nodes authenticate with the made-up tokens `ROTOR_CLIENT_TOKEN` and `ROTOR_CLUSTER_TOKEN`. Nodes reach each
other on port 8082, which is not published. Neither setup uses TLS.

Envoy balances streams, not load: each client holds one `Consume` stream, so with more nodes than clients some have no consumer and their
tasks are forwarded to another. The dashboard's "Dispatched by owner node" and "Sent to consumers by node" panels show
this.

The 10 million overlay, and every `k8s.sh` run, use 60 s partition leases instead of 15 s, so that a slow Azurite
does not make nodes lose their partitions. The overlay and `k8s.sh up 10m` also take snapshots every 10 minutes or
1,000,000 operations. A killed node's partitions then stay unserved for up to about a minute longer, and there is
more log to replay.

To try a failover, kill a replica and bring it back. Compose cannot kill a single replica, so use its container name,
as listed by `ps`; with the 10 million overlay it starts with `rotor-loadtest-cluster-10m-`.

```sh
docker compose -f loadtest/docker-compose.cluster.yml ps rotor
docker kill rotor-loadtest-cluster-rotor-3
docker start rotor-loadtest-cluster-rotor-3
```

The dashboard labels each node with its container's host name, the short container ID.

Its partitions move to the other nodes, and consumers connected to it reconnect. While partitions move, some
acknowledgments can be rejected; those tasks are redelivered when their leases expire. Envoy does not expose the
internal cluster service.
