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
| `ROTOR_STORAGE` | FileSystem | `FileSystem` or `Memory` |
| `ROTOR_DURABILITY` | CommitWindow | `None`, `Immediate` or `CommitWindow` |
| `ROTOR_CLIENT_TOKEN` | none | Bearer token clients must send |

For example: `TASKS=50000 ROTOR_DURABILITY=Immediate docker compose -f loadtest/docker-compose.yml up -d`.

Tasks rescheduled into the past count their distance to now as dispatch lag, so they show up in its high percentiles.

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
