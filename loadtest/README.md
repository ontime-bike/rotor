# Load test

Runs Rotor with a C# and a Java consumer, Prometheus (receiving Rotor's metrics over OTLP) and Grafana.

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
| `PAYLOAD_BYTES` | 256 | Payload size |
| `PREFETCH` | 2000 | Unacknowledged tasks per client |
| `PROCESSING_MS` | 5 | Simulated processing time per task |
| `RESCHEDULE_MIN_MS`, `RESCHEDULE_MAX_MS` | 1000, 9000 | How far ahead tasks are rescheduled |
| `PAST_RATIO` | 0.02 | Share rescheduled up to 1 s in the past |
| `INITIAL_SPREAD_MS` | `RESCHEDULE_MAX_MS` | Tasks are first scheduled at random within this time from now |
| `SEED_CONCURRENCY` | `8` | Batches of 500 tasks enqueued at once while seeding, per client |
| `ROTOR_STORAGE` | FileSystem | `FileSystem` or `Memory` |
| `ROTOR_DURABILITY` | CommitWindow | `None`, `Immediate` or `CommitWindow` |
| `ROTOR_CLIENT_TOKEN` | none | Bearer token clients must send |

For example: `TASKS=50000 ROTOR_DURABILITY=Immediate docker compose -f loadtest/docker-compose.yml up -d`.

Tasks rescheduled into the past count their distance to now as dispatch lag, so they show up in its high percentiles.

## Ten million tasks

`docker-compose.10m.yml` changes the single-node setup to this scenario:

| Queue | Client | Tasks | Period | Executions/s |
| --- | --- | --- | --- | --- |
| `hourly` | `csharp-client` | 8,000,000 | 1 hour | ~2,222 |
| `every-5m` | `java-client` | 2,000,000 | 5 minutes | ~6,667 |

Stop the other setups first, as they use the same ports. To try it at 1% of the size:

```sh
HOURLY_TASKS=80000 EVERY_5M_TASKS=20000 \
  docker compose -f loadtest/docker-compose.yml -f loadtest/docker-compose.10m.yml up -d --build
docker compose -f loadtest/docker-compose.yml -f loadtest/docker-compose.10m.yml logs -f csharp-client java-client
docker compose -f loadtest/docker-compose.yml -f loadtest/docker-compose.10m.yml down -v
```

Leave out `HOURLY_TASKS` and `EVERY_5M_TASKS` for the full size. The rate scales with the task counts.

Each task is first scheduled at a random time within its period, so the load is even from the start. It then runs
at a fixed period; runs missed while the server or client was away are skipped, not replayed. Seeding takes a
while at full size, and the clients log `seeding <done>/<total>` until it ends.

### Sizing

Measured over 16 minutes at full size on one 8-core, 31 GB machine running the server, both clients, Prometheus
and Grafana, with 256-byte payloads and the default `FileSystem` storage and `CommitWindow` durability:

- Seeding finished in about a minute, and both queues then held their target rates on average.
- The server used about 2 cores and 7 GiB of memory, rising to 12 GiB with the first snapshot. Give Docker at
  least 16 GB.
- `/data` peaked at 4 GB. Allow at least 10 GB of disk, more for larger payloads.
- A restart of the server was ready again in under 30 seconds.

A snapshot rewrites every task of a partition while that partition waits, so the scenario takes them every
10 minutes or 500,000 operations (`SNAPSHOT_INTERVAL_SECONDS`, `SNAPSHOT_INTERVAL_OPS`) instead of every minute
or 50,000. Longer intervals mean more log to replay after a restart. The rates dipped briefly around the first
snapshot. The scenario keeps the default of 64 partitions, about 156,000 tasks each. The partition count was not
tuned. The 10-million scenario has no cluster variant.

## Cluster behind a load balancer

`docker-compose.cluster.yml` runs three Rotor nodes in `Distributed` mode on shared Azurite storage, with Envoy in
front. Both clients connect only through Envoy. It uses the same host ports as the single-node setup, so stop that first.

```sh
docker compose -f loadtest/docker-compose.cluster.yml up -d --build
docker compose -f loadtest/docker-compose.cluster.yml logs -f csharp-client java-client
docker compose -f loadtest/docker-compose.cluster.yml down -v
```

- gRPC through Envoy: `localhost:8080`; Envoy admin and node health: http://localhost:9901/clusters
- Dashboard and Prometheus as above

The client variables above and `ROTOR_DURABILITY` (`Immediate` or `CommitWindow`) apply; `ROTOR_STORAGE` does not.
Clients and nodes authenticate with the made-up tokens `ROTOR_CLIENT_TOKEN` and `ROTOR_CLUSTER_TOKEN`. Nodes reach each
other on port 8082, which is not published. Neither setup uses TLS.

Envoy balances streams, not load: each client holds one `Consume` stream, so at least one node has no consumer and its
tasks are forwarded to another. The dashboard's "Dispatched by owner node" and "Sent to consumers by node" panels show
this.

To try a failover, kill a node and bring it back:

```sh
docker compose -f loadtest/docker-compose.cluster.yml kill rotor-3
docker compose -f loadtest/docker-compose.cluster.yml start rotor-3
```

Its partitions move to the other nodes, and consumers connected to it reconnect. While partitions move, some
acknowledgments can be rejected; those tasks are redelivered when their leases expire. Envoy does not expose the
internal cluster service.
