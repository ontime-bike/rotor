# Rotor Architecture

Rotor is a high-performance, persistent, partitioned task scheduling and dispatching service written in **C# (.NET)**. It replaces the coupled database-polled + message-broker pipeline (where broker disk persistence/ACK latency holds database transactions and locks open, bottlenecking around ~3,000 tasks/sec) with an in-memory **carousel slot index**, **single-writer partitions**, **pluggable WAL + snapshot persistence**, and **decoupled direct transport**.

---

## 1. Goals & Requirements

- **Queues**: Tasks belong to explicitly created queues, and a consumer receives the tasks of one of them.
- **Task model**: Each task has a queue, a `TaskId` unique within it, opaque `Payload`, and `ScheduleAt` timestamp.
- **Lifecycle**: Rotor dispatches eligible tasks (`ScheduleAt <= now`, oldest first) to consumers. Consumers process the task and reschedule it—normally in the future, occasionally in the past.
- **Atomicity**: Every state transition (`Scheduled -> InFlight -> Scheduled`) is atomic and version-checked so duplicate ACKs or concurrent reschedules cannot corrupt state.
- **Durability**: Configurable per environment—supports both **commit-window (group commit)** for high throughput and **immediate flush** for zero-RPO durability.
- **Pluggable persistence**: Supports **Memory**, **FileSystem**, and **Blob storage** (e.g. Azure Blob Storage) behind a single storage interface.
- **Dual deployment modes**:
  - **Single-node** for local development and small deployments (zero external coordination).
  - **Multi-node** for production horizontal scaling and failover.

---

## 2. High-Level Data Flow

```mermaid
flowchart LR
    P[Producers] -->|Enqueue| R[Router: hash(queue, taskId) % N]
    C[Consumers] -->|Reschedule (taskId, version, nextAt)| R
    R --> PE[PartitionEngine (Single-Writer Channel)]
    PE --> CI[CarouselIndex (Slots + Occupied Min-Heap)]
    PE --> WAL[Durability Layer (Immediate / CommitWindow)]
    WAL --> SB[(IRotorStorage: Memory / FileSystem / Blob)]
    PE -->|Dispatch oldest eligible| TD[ITaskDispatcher (RabbitMQ / gRPC)]
    TD --> C
```

---

## 3. Core Data Model & State Machine

Each task lives in exactly one partition (`partitionId = hash(queue, taskId) % PartitionCount`):

```csharp
public sealed record TaskItem(
    QueueId Queue,
    string TaskId,
    ReadOnlyMemory<byte> Payload,
    long ScheduleAtUnixMs,
    long Version,
    TaskState State,
    long? LeaseExpiresAtUnixMs);

public enum TaskState : byte
{
    Scheduled = 0,
    InFlight = 1
}
```

### Queues

A queue is created with `CreateQueue` before tasks can be added to it or consumed from it, removed with `DeleteQueue`, and listed with `ListQueues`. There is no default queue. `Enqueue`, `Delete` and `Consume` on an unknown queue fail with `NotFound`. Names have 1 to 100 ASCII letters, digits, `.`, `_` or `-`, and are case sensitive.

- **Scope**: a task is identified by `(Queue, TaskId)`, so the same ID in two queues is two tasks.
- **Definitions** are kept in `IRotorStorage`, outside the partitions, so any node can change them. Each node caches them, rereads them every `QueueRefreshIntervalMs` (1 s), and looks in storage at once for a queue it does not know.
- **Identity**: a queue is stored with a generation, which tasks carry too, so a queue recreated under the same name does not take over the old one's tasks.
- **Deletion** ends the queue's consumer streams with `NotFound`, and each partition deletes its tasks. Other nodes notice within the refresh interval: until then they can still accept and dispatch tasks of the queue, and tasks added through such a node to a queue already recreated under the name are deleted as the old queue's.

### State Transitions

1. **Enqueue**: Creates `TaskItem(version: 1, state: Scheduled)` (the version starts above that of any task deleted from the partition, so a reused ID ignores old acknowledgments) and inserts `TaskId` into `slotId = ScheduleAtUnixMs / SlotGranularityMs`.
2. **Dispatch**: When `slotId <= currentSlot`, moves `TaskItem` from `Scheduled(v)` to `InFlight(v, leaseExpiresAt = now + leaseDuration)` and removes it from the slot.
3. **Reschedule**: Consumer submits `(taskId, expectedVersion, newScheduleAt, optionalNewPayload)`.
   - If `task.Version == expectedVersion` and `task.State == InFlight`: increments `Version` to `v + 1`, updates `ScheduleAt` (and `Payload` if provided), sets `State = Scheduled`, and inserts into the target slot.
   - If `expectedVersion` does not match: safely ignored (idempotent handling of duplicate/stale consumer responses).
4. **Lease Expiry (Recovery)**: If an `InFlight` task is neither rescheduled nor renewed before `LeaseExpiresAtUnixMs`, the partition transitions it back to `Scheduled(v + 1)` in the current slot (at-least-once delivery; consumers must be idempotent on `(TaskId, Version)`).
5. **Lease Renewal (Heartbeat)**: For work longer than the lease, the consumer renews `(taskId, expectedVersion)`, which sets `leaseExpiresAt = now + leaseDuration` without changing the version. There is no maximum total duration. Each renewal is logged as a `Dispatch` WAL entry, so it survives a restart (within the commit window in `CommitWindow` mode). Like a late reschedule, a renewal that arrives after expiry but before the expiry sweep is accepted.

---

## 4. Carousel Slot Index & Past Rescheduling

Each partition maintains a `CarouselIndex` in memory:

- **Slot granularity**: Configurable (`SlotGranularityMs`, default `1000` ms or `100` ms).
- **Slot map**: `Dictionary<long, SortedSet<(ScheduleAt, TaskId)>>` mapping `slotId -> tasks ordered by due time`.
- **Occupied-slot index**: `PriorityQueue<long, long>` (min-heap of non-empty `slotId`s) paired with a `HashSet<long>` to prevent duplicate heap entries.

### Dispatch Loop
Each partition keeps one carousel per queue, and a queue only takes from its own.
On each tick (or immediately when a due task is inserted, or consumer capacity frees up):
1. Compute `currentSlot = nowUnixMs / SlotGranularityMs`.
2. While the min-heap's minimum `slotId <= currentSlot`:
   - Take the slot's tasks with `ScheduleAtUnixMs <= now`, oldest first; later tasks of the current slot stay until due.
   - Pop `slotId` once the slot is empty.
   - Transition each task to `InFlight` and emit to `ITaskDispatcher`, up to the room reserved on it beforehand.

### Handling Past Rescheduling
When a consumer reschedules a task with `newScheduleAt < now`:
- Its `slotId` is strictly less than `currentSlot`.
- Inserting `slotId` into the occupied-slot min-heap automatically places it at the **front** of the next dispatch pass, preserving oldest-first ordering in O(log S) without scanning empty slots between `newScheduleAt` and `now`.

---

## 5. Partitioned Single-Writer Engine

Each partition runs a dedicated `PartitionEngine` backed by a bounded `System.Threading.Channels.Channel<PartitionCommand>` configured with `SingleReader = true`:

- **Zero lock contention**: Only the partition's single reader loop mutates the task map, carousel index, and WAL buffer.
- **High throughput**: One partition comfortably handles tens of thousands of in-memory transitions per second; `N` partitions scale linearly across CPU cores and nodes.
- **Backpressure**: Bounded channels and configurable `MaxInFlightPerPartition` (which applies to each queue) protect memory and downstream consumers.

---

## 6. Pluggable Persistence & Configurable Durability

### Storage Interface (`IRotorStorage`)
Every partition persists to an isolated prefix (`partitions/{partitionId}/`) using two primitives:
- **WAL segments**: Append-only binary log of `WalEntry` records (`Enqueue`, `Dispatch`, `Reschedule`, `RequeueExpired`, `Delete`), tagged with the partition's **fencing token** (`Epoch`).
- **Snapshots**: Periodic full serialization of the partition's live `TaskItem` map + `LastAppliedSequence`. Once a snapshot is durably written and its manifest updated, older WAL segments are truncated. Snapshots are gzipped at the fastest level; uncompressed ones written by earlier versions are still read.

On partition startup (or failover), `PartitionEngine` loads the latest snapshot, replays all WAL entries with `Sequence > LastAppliedSequence`, and then builds the `CarouselIndex` once from the last state of each task.

Queue definitions live next to the partitions (`queues/`). WAL entries and snapshots name their queue; data written before queues existed cannot be read, so such a deployment has to start from empty storage.

### Backends

| Backend | Package | WAL Mechanism | Snapshot Mechanism | Best For |
|---|---|---|---|---|
| **Memory** | `Rotor.Storage.Memory` | No-op | No-op | Unit tests, ephemeral dev |
| **FileSystem** | `Rotor.Storage.FileSystem` | Append-only segment files + `Flush(flushToDisk: true)` | Atomic temp-file write + rename | Single-node dev/staging, local NVMe |
| **Azure Blob** | `Rotor.Storage.AzureBlob` | Append Blob or batched Block Blob segments | Block Blob + atomic manifest pointer | Multi-node production with shared durable state |
| **S3** | `Rotor.Storage.S3` | One object per flush, written with `If-None-Match: *` | Object + manifest replaced with `If-Match` | Multi-node production on AWS or an S3-compatible store |

### S3 and S3-compatible stores

S3 objects cannot be appended to and have no leases, so both fencing and coordination rest on conditional writes:

- A partition's manifest names the owning epoch, the current snapshot and one log per opening. Each flush writes the next object of the writer's log, on condition that it does not exist.
- A new owner replaces the manifest (`If-Match`), then writes an empty object at the next position of every older log. The former owner's next write fails with `StaleEpochException`. These seals are kept.
- A snapshot is written first and published by replacing the manifest; the WAL objects it covers are then deleted one by one.
- Rotor checks at startup that the store refuses a write whose condition does not hold, and does not start otherwise. Tests run against MinIO only. AWS S3 and Cloudflare R2 are untested. The S3 API of Google Cloud Storage expresses preconditions with its own headers, so it is not expected to pass the check.
- Every flush is a billed PUT per partition, and recovery reads one object per flush since the last snapshot. A longer `FlushIntervalMs` lowers both costs.

### Durability Modes (`DurabilityMode`)
Configured per deployment via `DurabilityOptions`:

- **`Immediate`**: Flushes each WAL batch to `IRotorStorage` before acknowledging an `Enqueue`/`Reschedule` or emitting a `Dispatch`. Guarantees RPO = 0; throughput is bounded by storage flush latency.
- **`CommitWindow`**: Buffers `WalEntry` records in memory and flushes when either `MaxBatchSize` (e.g. `500` ops) or `FlushIntervalMs` (e.g. `10–100` ms) is reached. Maximizes throughput (especially critical for Blob storage) with bounded RPO (`<= FlushIntervalMs`).
- **`None`**: Disables WAL and snapshots (paired with `Rotor.Storage.Memory`).

---

## 7. Deployment Modes: Single-Node vs. Multi-Node

Because partitions are self-contained, the core engine is identical in both modes; only `IPartitionCoordinator` changes.

### Single-Node Mode (`Rotor.Cluster.SingleNode`)
- Assigns all partitions `0..N-1` to the local process at startup.
- Zero external coordination dependencies; pairs naturally with `Memory` or `FileSystem` storage for local development.

### Multi-Node Mode (`Rotor.Cluster.Distributed`)
- **Partition leasing**: Nodes compete for leases on partitions `0..N-1`, held in the cluster store (below), and rebalance to hold roughly `N / LiveNodes` partitions each.
- **Fencing tokens (`Epoch`)**: Every lease acquisition increments a monotonic `Epoch` for that partition. `IRotorStorage` rejects any WAL/snapshot write carrying a stale `Epoch`, preventing split-brain corruption if a paused node wakes up.
- **Failover**: When a node dies, its leases expire; surviving nodes acquire the orphaned partitions, load each partition's latest snapshot + WAL tail from shared storage, and resume dispatching.
- **Request routing**: Producers and consumers route by `hash(queue, taskId) % N` to the owning node (or send to any node, which forwards internally over gRPC).

**Implementation notes**
- Each node takes `N / LiveNodes` partitions (the remainder goes to the lowest node IDs) and gives up any excess. A node that cannot renew a lease closes the partition before the lease can run out.
- Nodes rebalance every `RebalanceIntervalSeconds` and recover at most `MaxConcurrentRecoveries` partitions at a time, leasing each only when its recovery can start. Leases are renewed apart from this.
- A faulted partition is closed and released, and then reopened under a new epoch.
- A stopping node first leases no more tasks and reserves no more room on its consumers, while it still takes acknowledgments and heartbeats. Once nothing is in flight, or after `Rotor:DrainTimeoutSeconds` (5 s by default; 0 skips the wait), it closes the streams. This time comes out of the host's shutdown timeout.
- A node that is shutting down leaves the registry first and hands its partitions over while its server still forwards requests. It closes 4 partitions at a time; the others keep their leases and stay open until their turn.
- A partition closed for a handover or a shutdown writes a snapshot first, at most 4 at a time and for at most `SnapshotOnCloseTimeoutSeconds`. A stopping node allows two thirds of the host's shutdown timeout (`Rotor:ShutdownTimeoutSeconds`, 50 s by default) for all of them. Keep the timeout below the time the platform allows before it kills the process.
- Recovery reads the snapshot and WAL as streams. S3 WAL objects, one per flush, are still fetched whole. Snapshots are written as they are encoded, so each one holds a chunk rather than its whole size: 64 KiB on the file system, and an 8 MiB block on Azure Blob or part of a multipart upload on S3 once it outgrows one.
- Fencing does not compare epochs on each write. The new owner rewrites the partition's manifest and seals its WAL segments, so the former owner's conditional writes fail.
- Under `CommitWindow`, a stalled former owner can still acknowledge requests until its next flush is refused; those are lost. `Immediate` never acknowledges them.
- Nodes forward `Enqueue`, `Delete`, acks and heartbeats to the owner through an internal gRPC service on a port of its own (§10, Security). `AdvertisedAddress` must name that port. When omitted, it is the machine name with the internal listener's scheme and port, which only suits networks where nodes resolve each other by host name.
- **Consumers connect to any node** on the public port, typically through one load balancer that speaks HTTP/2; nodes still reach each other directly at `AdvertisedAddress`. A partition reserves room for a queue on its own node's consumers of it first. While they have none, it also asks every other node over the internal `Relay` stream, takes the first grant and returns the others. The node holding the consumer delivers the task and forwards its acks and heartbeats to the owner, so `max_in_flight` holds per consumer stream however many nodes feed it, and nothing is leased while no node has room.
  - Consumers on the owner's node are preferred, so competing consumers on different nodes are not loaded evenly until the nearer ones are full. A new node is asked within a lease renewal interval.
  - If a relay breaks, or a consumer's node leaves, the tasks on the way are redelivered when their leases expire. Lease expiry is an absolute time, so node clocks must be synchronized.
- Distributed mode requires `AzureBlob` or `S3` storage and a durability mode other than `None`.

### Cluster store (`IClusterStore`)

The node registry and partition leases sit behind `IClusterStore`, chosen by `Rotor:Cluster:Store` independently of the storage provider, which is the default. It needs no orchestrator, so nodes can run on VMs or containers anywhere they reach the store and each other.

- **`AzureBlob`**: blob leases, which the service expires.
- **`S3`**: one object per partition (owner, epoch, time to live), acquired and renewed with conditional writes. A lease has expired when the object has not been rewritten for its time to live plus a second, by the store's clock.
- **`Kubernetes`**: one `coordination.k8s.io/v1` `Lease` per partition and per node, changed only on the `resourceVersion` that was read. As in Kubernetes leader election, a lease has expired once a node has seen it unchanged for its duration, so clocks do not matter, but a node that has just started waits that long before taking over a dead node's partitions. Settings under `Rotor:Cluster`: `Namespace` (default: the pod's), `LeasePrefix` (default `rotor`; one per cluster in a namespace) and `Kubeconfig` (default: the pod's service account, else the local kubeconfig). It needs `get`, `list`, `create`, `update`, `patch` and `delete` on `leases`.

  Each partition's epoch is kept on its `Lease`, and starts from the current Unix time when there is none, so that it stays above the epochs already in storage. Changing an existing cluster to `Kubernetes` therefore works; changing back to `AzureBlob` or `S3` needs empty storage. Stop every node before changing the store.

---

## 8. Transport Abstraction (`ITaskDispatcher`)

Consumer I/O is decoupled from the partition's storage commit path so slow broker or consumer ACKs never hold storage transactions or partition loops open:

Delivery is push-based with consumer-controlled flow: each consumer subscribes with `max_in_flight`, and consumers of a queue compete for its tasks, across nodes in multi-node mode (§7). Each `Consume` stream takes one queue. A partition first reserves room with `ReserveAsync(queue, max)` and only then leases tasks, so while no consumer has room, due tasks stay `Scheduled` and nothing is written to the WAL. Room is counted per queue, so a queue whose consumers are full or absent holds back no other. Partitions waiting for room are served in the order they asked; oldest-first ordering holds within a queue of a partition, not across them.

Over gRPC, consumers send `Heartbeat` messages on the `Consume` stream and get one `HeartbeatResult` per task. A renewed task keeps counting against `max_in_flight`; after a reconnect, the first heartbeat counts it against the new stream. A rejected heartbeat means the lease is lost. Stream liveness alone renews nothing.

- **`Rotor.Transport.Grpc` (Primary)**: Direct bidirectional gRPC streaming between Rotor and consumers. Eliminates broker disk-persistence/ACK overhead in the hot path and maximizes throughput.
- **`Rotor.Transport.RabbitMq` (Optional)**: Batched publishes and reschedule consumption for incremental migration from existing RabbitMQ-based consumers.

---

**C# consumer SDK (`Rotor.Client`).** `RotorClient` offers `CreateQueueAsync`, `DeleteQueueAsync`, `ListQueuesAsync`, and `EnqueueAsync`, `DeleteAsync` and `ConsumeAsync` on a queue, whose handler returns `TaskResult.Complete()` or `TaskResult.Reschedule(...)`. It runs at most `MaxInFlight` handlers, renews each lease at a third of its duration, batches acks, and reconnects with exponential backoff, after which it renews running tasks and resends unanswered acks. A handler's token is cancelled when its lease is lost or runs out, even while disconnected; the client times this from the `lease_remaining_ms` the server sends, so its clock need not match the server's. To stop, it sends `Drain`, so that the server delivers nothing more on the stream, and waits up to `DrainTimeout` for running handlers and their acks.

**Java consumer SDK (`sdk/java`, Java 17).** `io.rotor.client.RotorClient` mirrors the C# one and behaves the same on leases, acks, reconnects and draining. `consume` returns a `RotorConsumer`, whose `stop()` or `close()` drains it and whose `completion()` fails if the server refuses it. Each handler runs on its own thread, at most `maxInFlight` of them; where C# cancels a token, the thread is interrupted and `TaskContext.isCancelled()` turns true. `mvn package` at the repository root builds it and the Java load-test client; its end-to-end tests run only when `ROTOR_SERVER_DLL` names a built `Rotor.Host.dll`.

## 9. C# / .NET Solution Structure

```text
Rotor.sln
├── docs/
│   └── architecture.md
├── pom.xml                         # Maven build of the Java modules
├── sdk/java/                       # Java consumer SDK
├── src/
│   ├── Rotor.Core/                 # TaskItem, CarouselIndex, PartitionEngine, core interfaces
│   ├── Rotor.Client/               # C# consumer SDK
│   ├── Rotor.Storage.Memory/       # In-memory IRotorStorage
│   ├── Rotor.Storage.FileSystem/   # Local disk WAL + snapshots
│   ├── Rotor.Storage.AzureBlob/    # Azure Blob WAL + snapshots
│   ├── Rotor.Storage.S3/           # S3-compatible WAL + snapshots
│   ├── Rotor.Cluster.SingleNode/   # Local static partition ownership
│   ├── Rotor.Cluster.Distributed/  # Lease-based multi-node coordinator + fencing
│   ├── Rotor.Transport.RabbitMq/   # RabbitMQ dispatcher & reschedule consumer
│   ├── Rotor.Transport.Grpc/       # gRPC streaming transport + internal forwarding
│   └── Rotor.Host/                 # ASP.NET Core / Generic Host, DI, health checks, OTel
└── tests/
    ├── Rotor.Core.Tests/           # Unit, carousel, lease-expiry, and crash-recovery tests
    └── Rotor.Benchmarks/           # BenchmarkDotNet throughput & latency suites
```

---

## 10. Configuration Schema (`appsettings.json`)

```json
{
  "Rotor": {
    "PartitionCount": 64,
    "SlotGranularityMs": 1000,
    "QueueRefreshIntervalMs": 1000,
    "DefaultLeaseDurationMs": 30000,
    "Cluster": {
      "Mode": "SingleNode", // "SingleNode" | "Distributed"
      // Distributed only:
      "Store": "", // "AzureBlob" | "S3"; the storage provider when omitted
      "AdvertisedAddress": "http://rotor-0:8080", // gRPC URL the other nodes use; machine name and internal port when omitted
      "NodeId": "", // generated when empty
      "LeaseDurationSeconds": 15, // 15 to 60
      "RebalanceIntervalSeconds": 5, // 5, or a third of the lease if shorter, when omitted
      "MaxConcurrentRecoveries": 4,
      "ConnectionString": "", // leases and node registry; defaults to the storage account
      "ServiceUri": "" // the same, without keys; defaults to the storage account
    },
    "DrainTimeoutSeconds": 5,
    "ShutdownTimeoutSeconds": 50,
    "Storage": {
      "Provider": "FileSystem", // "Memory" | "FileSystem" | "AzureBlob" | "S3"
      "ConnectionString": "./data/rotor", // a directory, or an Azure Storage connection string
      "ServiceUri": "", // AzureBlob without keys: https://<account>.blob.core.windows.net; replaces ConnectionString
      "Container": "rotor", // AzureBlob only
      // S3 only (ConnectionString is ignored):
      "Bucket": "rotor", // created when missing, if permitted
      "Region": "", // from the AWS environment when omitted
      "ServiceUrl": "", // S3-compatible stores: http://minio:9000
      "ForcePathStyle": false, // true for MinIO
      "AccessKey": "", // with SecretKey; the AWS default credential chain (IAM role, IRSA) when omitted
      "SecretKey": "",
      "SnapshotIntervalOps": 50000,
      "SnapshotIntervalSeconds": 60,
      "SnapshotOnCloseTimeoutSeconds": 10
    },
    "Durability": {
      "Mode": "CommitWindow", // "None" | "Immediate" | "CommitWindow"
      "FlushIntervalMs": 20,
      "MaxBatchSize": 500
    },
    "Transport": {
      "Provider": "Grpc" // "Grpc" | "RabbitMq"
    }
  }
}
```

---

### Azure identity

With a `ServiceUri`, Rotor authenticates to Blob Storage with `DefaultAzureCredential` (workload identity on AKS, managed identity, or a developer's `az login`) and needs no key. The identity needs `Storage Blob Data Contributor` on the container. `Cluster:ConnectionString`, then `Cluster:ServiceUri`, override the storage settings for leases. See `deploy/README.md`.

### S3 credentials

An S3 cluster store reads `ServiceUrl`, `Region`, `AccessKey`, `SecretKey`, `ForcePathStyle` and `Bucket` from `Rotor:Cluster`, each falling back to `Rotor:Storage`. The identity needs `s3:ListBucket`, `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject` and `s3:AbortMultipartUpload` on the bucket, and `s3:CreateBucket` only if Rotor is to create it.

### Security

Each gRPC listener is a Kestrel endpoint. `Grpc` (:8080) serves clients. `Internal` (`http://0.0.0.0:8082` unless configured, opened only in Distributed mode) serves other nodes. Each rejects the other's service, but the internal port should still not be reachable by clients.

| Setting (`Rotor:Security:`) | Effect |
|---|---|
| `Client:Token` | Calls on `Grpc` must send `authorization: Bearer <token>`. |
| `Client:ClientCaPath` | `Grpc` requires a client certificate issued by this CA (PEM). |
| `Cluster:Token` | Nodes send it and require it on `Internal`. |
| `Cluster:CaPath` | CA that signs node certificates; the system's authorities are trusted when unset. |
| `Cluster:CertificatePath`, `Cluster:KeyPath` | Certificate a node presents to other nodes (PEM). |
| `Cluster:RequireClientCertificate` | `Internal` requires a certificate issued by `CaPath`. |

- TLS is on when an endpoint's `Url` is `https://`, with `Certificate:Path` and `Certificate:KeyPath` under `Kestrel:Endpoints:<name>`. For the internal port, `AdvertisedAddress` must be `https://` too, with a host name the certificate covers.
- A node certificate used for mutual TLS needs both the server and client authentication usages. Give nodes a CA of their own: any certificate it signs is accepted as a node. Where certificates are required, a `Sni` entry may not set another `ClientCertificateMode`.
- Everything is off by default. A token sent without TLS can be read on the network. Tokens are shared secrets, with no per-client identity, and changing one or a certificate needs a restart.
- The health endpoints (:8081 and gRPC health) are not authenticated.

## 11. Observability

Expose OpenTelemetry metrics and structured logs per partition:
- `rotor.tasks.dispatched` (counter)
- `rotor.tasks.rescheduled` (counter, tagged `in_past=true|false`)
- `rotor.tasks.lease_expired` (counter)
- `rotor.dispatch.lag_ms` (histogram: `now - schedule_at`)
- `rotor.wal.flush_duration_ms` & `rotor.wal.batch_size` (histograms)
- `rotor.snapshots` (counter by `reason`: `periodic` or `close`, and `result`: `ok` or `error`), `rotor.snapshot.duration_ms` & `rotor.snapshot.size_bytes` (histograms; size only of those written), `rotor.snapshot.uncompressed_size_bytes` (the same snapshots before compression)
- `rotor.partition.in_flight` & `rotor.partition.scheduled` (gauges)
- `rotor.partitions` (gauge by `state`: `open`, `opening`, `closing` or `faulted`) & `rotor.partition.recovery_duration_ms` (histogram by `result`)
- `rotor.partition.recovery_phase_duration_ms` (histogram by `phase`: `snapshot`, loading it, or `wal`, reading and replaying the log after it) & `rotor.partition.recovery_wal_records` (histogram: records replayed per recovery)
- `rotor.partition.transitions` (counter by `event`: `acquired`, `released`, `lost` or `faulted`)
- `rotor.cluster.lease_operations` (counter by `op`: `acquire`, `renew` or `release`, and `result`) & `rotor.cluster.lease_operation_duration_ms` (histogram by `op`), measured the same for every cluster store

The task, dispatch lag, partition and transport metrics are tagged with `queue`; the WAL ones are not, as queues share a partition's log.

---

## 12. Implementation Phases

1. **Phase 1 — Core & Single-Node**: `Rotor.Core` (`CarouselIndex`, `PartitionEngine`, WAL/snapshot framing), `Rotor.Storage.Memory`, `Rotor.Storage.FileSystem`, `Rotor.Cluster.SingleNode`, unit/recovery tests, and throughput benchmarks.
2. **Phase 2 — Transport & Host**: `Rotor.Host`, `Rotor.Transport.Grpc` (primary high-throughput streaming transport), optional `Rotor.Transport.RabbitMq` adapter, and OpenTelemetry metrics.
3. **Phase 3 — Multi-Node & Blob**: `Rotor.Storage.AzureBlob`, `Rotor.Cluster.Distributed` (leases + fencing tokens), and internal gRPC forwarding of requests and dispatch.
