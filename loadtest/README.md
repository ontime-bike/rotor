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

Each client creates `TASKS` tasks and then reschedules every task it receives. With the defaults
(10000 tasks per client, rescheduled 1-9 s ahead) the total is about 4000 tasks/s.

| Variable | Default | Meaning |
|---|---|---|
| `TASKS` | 10000 | Tasks per client |
| `PAYLOAD_BYTES` | 256 | Payload size |
| `PREFETCH` | 2000 | Unacknowledged tasks per client |
| `PROCESSING_MS` | 5 | Simulated processing time per task |
| `RESCHEDULE_MIN_MS`, `RESCHEDULE_MAX_MS` | 1000, 9000 | How far ahead tasks are rescheduled |
| `PAST_RATIO` | 0.02 | Share rescheduled up to 1 s in the past |
| `ROTOR_STORAGE` | FileSystem | `FileSystem` or `Memory` |
| `ROTOR_DURABILITY` | CommitWindow | `None`, `Immediate` or `CommitWindow` |

For example: `TASKS=50000 ROTOR_DURABILITY=Immediate docker compose -f loadtest/docker-compose.yml up -d`.

Tasks rescheduled into the past count their distance to now as dispatch lag, so they show up in its high percentiles.
