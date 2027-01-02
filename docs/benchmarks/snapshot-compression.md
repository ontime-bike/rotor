# Gzipped snapshots and deferred indexing

One partition of 156,000 tasks with 256-byte payloads, and 300,000 reschedules in the log (100 per append). Before is `5e246df`. One run each on an idle 8-core machine, with Azurite on the same machine and no CPU limits.

| Storage, payload | Snapshot size | Snapshot write | Recovery: snapshot + WAL |
|---|---|---|---|
| File, zeros, before | 48.6 MB | 0.2 s | 1.0 + 1.5 s |
| File, zeros, after | 1.5 MB | 0.2 s | 0.6 + 1.0 s |
| File, random, before | 48.6 MB | 0.1 s | 0.4 + 1.3 s |
| File, random, after | 43.6 MB | 0.6 s | 0.6 + 0.7 s |
| Azurite, zeros, before | 48.6 MB | 1.3 s | 0.7 + 1.4 s |
| Azurite, zeros, after | 1.5 MB | 0.3 s | 0.7 + 1.0 s |
| Azurite, random, before | 48.6 MB | 1.1 s | 0.3 + 1.1 s |
| Azurite, random, after | 43.6 MB | 1.3 s | 0.4 + 0.6 s |

- The load test sent zero payloads when these were measured, which overstates what compression saves. Random payloads are the worst case.
- 156,000 of the JSON payloads the load test sends now encode to 10.8 MB instead of 48.6 MB, in 0.4 s (no storage).
- Neither build takes minutes here, so snapshot size and replay do not by themselves explain durations of minutes seen under load.
