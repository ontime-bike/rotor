# Open items

Left for the owner to decide, to be addressed in later phases.

## Security
- Load test: neither setup uses TLS, and the clients cannot be given a custom CA or client certificate.
- Tokens are shared secrets: no per-client identity or authorization, and no rotation without a restart.
- Health endpoints are unauthenticated.
- The latest Devin Review of PR #5 reports 2 findings without PR comments; check them in the review UI.

## Reliability
- `CommitWindow`: a stalled former owner can acknowledge requests that are then lost, and a crash can lose a lease renewal.
- Acknowledgments for a partition that is moving can be rejected; the task is redelivered when its lease expires.
- Scaling at 10 million tasks has not been re-measured since recovery was made streaming and bounded. The .NET heap limit (by default 75% of the 4 GiB container limit) may still be too low for the tasks of half the partitions.
- A stopping node waits `DrainTimeoutSeconds` for its tasks in flight, and the whole of it if any task runs longer. It can still take over a partition during that wait, if another node leaves.
- A partition waiting for a recovery slot has no owner, and requests for it fail after 5 s. Forwarded requests are not retried on `Unavailable`.
- A partition closed after a crash, a fault, a lost lease or a snapshot that ran out of time leaves its WAL to be replayed. A snapshot cut short after it was published leaves the old WAL objects behind.
- Versions that do not know gzipped snapshots cannot read them, so such a version can neither take over a partition during the rolling upgrade nor be rolled back to without losing access to snapshotted partitions.
- A snapshot on close lengthens the time a moving partition has no owner, and partitions given up in a rebalance are closed one at a time. Neither is measured at 10 million tasks.
- Node clocks must be synchronized, because lease expiry is an absolute time.
- Heartbeats can keep a task leased forever; there is no maximum duration.
- While a node shuts down, a consumer can see `Internal` or `Cancelled` instead of `Unavailable`, so consumers should reconnect after any error.
- Windows: directory entries are not synced (accepted for development; not verified).

## Testing
- Real Azure Storage (Premium `BlockBlobStorage`) has run 10 million tasks at about 8,900 tasks/s from a local machine
  ([results](benchmarks/10m-azure-premium.md)). Still to do: latency with Rotor in AKS in the same region, a soak of several
  hours, and failover against real storage.
- Maximum throughput is unmeasured, for one node or a cluster; load tests ran at fixed rates of about 8,900 tasks/s once caught up (10 million tasks).
- A silent network cut between nodes, and the keepalive that should detect it, are untested.

## Features and operations
- Queues: each node learns of a deletion up to 1 s late, and tasks added through such a node to a recreated queue are lost.
- Queues: a `Consume` stream takes one queue. There are no topics or subscriptions (several groups each receiving every task).
- Queues: no per-queue authorization or settings, and each queue costs every partition a little on each pass, so thousands of queues are untested.
- Upgrading to queues needs empty storage and all nodes and clients upgraded together.
- RabbitMQ transport (optional in Phase 2) is not started.
- No maximum payload size: a task close to 4 MiB can be accepted but too large for a default client.
- Consumers on a partition owner's node are preferred, so competing consumers are unevenly loaded.
- `rotor-cli` has no options for TLS certificates.
- Consumer SDKs (C# in `src/Rotor.Client`, Java in `sdk/java`) are not published as packages.
- The Java SDK runs each handler on a platform thread, so a large `maxInFlight` with blocking handlers means as many threads.
- The Java SDK reads client keys only as unencrypted PKCS#8 PEM.
- A stopping SDK consumer leaves tasks already on the way to it until their lease expires; there is no way to hand them back.
- The Azurite image is not pinned to a version.
- S3: tested against MinIO only, not AWS S3 or Cloudflare R2; no load test or request-cost estimate. Google Cloud Storage likely needs its own backend.
- S3: a crash during a snapshot or compaction can leave unused objects, and seals are kept for good; nothing removes them. A multipart snapshot upload cut off by a crash stays until the bucket has a lifecycle rule that aborts incomplete uploads.
- S3: Terraform creates no S3 resources. The Compose overlay and `k8s.sh` run S3 load tests on MinIO only.
- Kubernetes `Lease` cluster store: no load test, and not run on AKS. Changing from it back to the Azure Blob or S3 store on the same storage does not work, because its epochs are higher. Uninstalling the chart leaves the `Lease` objects.
- The MinIO test image is Chainguard's build, pinned by digest, since `minio/minio` can no longer be pulled.
- Azure deployment (`deploy/`): Rotor has never run in AKS. No pipeline builds or releases it, and Terraform keeps local state.
- Azure deployment: the storage account and registry have public endpoints (signed-in access only); no private endpoints or network rules.
- Helm chart: no TLS between nodes, NetworkPolicy, or metrics collector and dashboard.
