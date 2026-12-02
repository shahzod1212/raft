# Reproducible experiments

The experiment harness compares the project's three modes—`RAFT`, `RAFT-DA`, and `ALO`—with 3- and 5-node clusters. It runs each cluster size and mode against 50/50 and 5/95 write/read mixes, using a Zipfian key distribution, a 16-billion-key keyspace, and 1 KiB values.

## Requirements and run

- Docker Desktop with Docker Compose v2
- Java 21/Maven for local development; Docker builds the application image
- Python 3 for dependency-free SVG chart generation

From PowerShell in this directory:

```powershell
.\run-experiments.ps1
```

Defaults are 1 CPU and 512 MiB per node, 1,000 operations per mix, one trial, 4 load-generator workers, and a 10 ms RAFT-DA apply delay. The Compose clusters use a 1,000–1,500 ms election timeout and 200 ms heartbeat to avoid spuriously losing leadership under the local container CPU limits. For presentation-quality repeated measurements, increase the sample and repetitions:

```powershell
.\run-experiments.ps1 -Operations 10000 -Repeats 3
```

Override the equal per-node resource limits consistently for every system with `-NodeCpus` and `-NodeMemory`. RAFT-DA's delay is configurable with `-ApplyDelayMs`.

## RAFT fault-tolerance demonstration

Run the separate, isolated three-node RAFT reliability test from PowerShell:

```powershell
.\run-raft-fault-test.ps1
```

By default, it writes 100 keys in each of five phases: baseline, one follower down, follower recovered, leader failover, and cluster recovered. It then verifies all acknowledged values, stops both remaining nodes to remove the majority, checks that a write and quorum-confirmed read each fail closed with HTTP 503, restores the nodes, waits for catch-up, and verifies all acknowledged values again. Finally, it force-stops all three nodes, restarts them with their persistent volumes intact, waits for a new leader, and verifies all acknowledged values once more. Leader status is sampled every 200 ms during failover. Each run uses an isolated Compose project and named volumes and cleans up only its own containers and volumes.

The generated `fault-tolerance.html` includes a latency-over-time graph with the leader-election and majority-outage intervals shaded. Its event table records HTTP 503 checks, node stops/rejoins, and the count of acknowledged values verified after recovery. `fault-observations.csv`, `fault-events.csv`, and `fault-summary.csv` preserve measurements. Use `-OperationsPerPhase` to change the per-phase write count. For repeat runs, invoke the script separately; each run writes into its own timestamped results folder:

```powershell
1..3 | ForEach-Object { .\run-raft-fault-test.ps1 -OperationsPerPhase 100 }
```

These are repeatable crash-stop and local persistence experiments, not exhaustive reliability proof. They do not test network partitions, disk corruption, Byzantine behavior, long-duration operation, concurrent client traffic during failover, or independent hosts. Repeat trials and report all outcomes rather than selecting only successful runs.

The harness builds and starts one cluster configuration at a time, waits for a leader, takes before/after node metrics, runs the load, records a CSV row, and removes only that experiment's containers and named volumes. Host `data/` is not used. Results and generated charts are saved in a new timestamped folder under `results/`.

## Measurements and interpretation

Each row in `results.csv` identifies the mode, node count, trial, workload mix, resource limits, successes/failures, throughput, overall and per-operation p95 latency, average process CPU utilization against the cluster's total CPU limit, aggregate Raft JSON payload I/O, and total on-disk bytes.

`graphs.html` presents throughput, read/write p95 latency, CPU, Raft payload I/O, and disk usage. Bars are trial means; error bars show one standard deviation when at least two trials are available. A single trial cannot estimate variation. Use the same `Operations`, `Repeats`, resource limits, and apply delay for the systems being compared. Check `Failed` is zero before interpreting a row.

CPU and memory limits are equal **per container**; 5-node clusters therefore receive more total resources than 3-node clusters. All nodes run on the same Docker host, so this is not a comparison across isolated physical machines. Raft payload I/O counts serialized JSON bodies, not TCP/IP or HTTP-header overhead. The 16-billion value is a keyspace bound, not a preloaded 16-billion-record dataset; reads may report misses.

The source article was not provided. These graphs are reproducible measurements of this implementation and are not represented as reproductions of the article's figures or tables.
