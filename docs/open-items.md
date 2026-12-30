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
- Node clocks must be synchronized, because lease expiry is an absolute time.
- Heartbeats can keep a task leased forever; there is no maximum duration.
- Windows: directory entries are not synced (accepted for development; not verified).
- `GrpcTransportTests.ShutdownClosesOpenConsumerStreams` fails about 1 run in 40 (`Cancelled` instead of `Unavailable`).
- `CapacityGatingTests.RoomReservedForATaskThatIsGoneIsReturned` (core) can fail intermittently.

## Testing
- Nothing has run against real Azure, only Azurite.
- Maximum throughput is unmeasured, for one node or a cluster; load tests ran at a fixed 4,000 tasks/s.
- A silent network cut between nodes, and the keepalive that should detect it, are untested.

## Features and operations
- RabbitMQ transport (optional in Phase 2) is not started.
- No maximum payload size: a task close to 4 MiB can be accepted but too large for a default client.
- Consumers on a partition owner's node are preferred, so competing consumers are unevenly loaded.
- No consumer library; consumers send heartbeats themselves.
- The Azurite image is not pinned to a version.
