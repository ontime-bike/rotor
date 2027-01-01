# 10 million tasks on Azure Premium Blob Storage

One run of the `10m` load test with Rotor on a local machine and its data in a real Azure Storage account. The figures
below are read from the Grafana screenshots of the run, which covers about 15 minutes.

## Setup

- 3 Rotor pods on a local Kubernetes cluster, with the load test consumers beside them.
- Storage: Azure Premium `BlockBlobStorage`, reached from the local machine over the public internet
  ([how to set it up](../../deploy/README.md#local-load-test-against-azure-storage)).
- 12 queues, 10.02 million tasks: one of 8M due every hour, one of 20K every hour, and ten of 200K every 5 minutes.
  At a steady state that is about 8,900 tasks/s.

The machine, the Azure region and the internet link were not recorded.

## Results

| Measure | Observed |
|---|---|
| Enqueue rate while seeding | about 14–23K tasks/s |
| Steady dispatch and reschedule rate | about 8.9K tasks/s (peak about 22K/s while catching up) |
| Catch-up after consumers started | about 2 minutes, with dispatch lag at the top of the chart (1 min) |
| Dispatch lag after catch-up | 0 ms on the chart (p50, p95, p99, and p95 of every queue) |
| WAL flush, seeding | p50 about 150 ms, p95 250–800 ms, p99 about 1 s |
| WAL flush, steady | p50 about 40 ms, p95 about 80–100 ms, p99 about 100–200 ms |
| Lease expiries | none shown |
| Backlog | flat at 10M scheduled, a few hundred in flight |

## Overview

![Throughput, dispatch lag and totals](images/10m-azure-premium-overview.png)

## WAL and backlog

![Lease expiries, partition backlog, WAL flush duration and batch size](images/10m-azure-premium-wal.png)

## Nodes

The three pods dispatched about the same share (3.06K, 2.92K and 2.91K tasks/s). All 12 consumers were connected to one
pod, so the other two reached them through the cross-node relay.

![Dispatch and consumers by node](images/10m-azure-premium-nodes.png)

## Queues

Every queue settled at its target rate.

![Dispatch rate and p95 lag by queue](images/10m-azure-premium-queues.png)

## Not covered

- Rotor running in AKS, next to the storage account.
- A soak of several hours, and whether a snapshot was taken during this run.
- Node failure or scaling against Azure Storage.
- Maximum throughput: the load has a fixed rate.
