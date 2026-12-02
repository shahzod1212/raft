# Raft Key-Value Store

A Java 21 and Spring Boot key-value service that replicates writes with the Raft consensus protocol. It includes a REST API, leader election, log replication, state-machine storage, optional snapshots, Docker Compose deployments, workload generation, and experiment/report scripts.

This is an educational and experimental project. Its crash-fault results demonstrate the behavior observed in the tested configuration; they are not a production availability guarantee or a formal proof of Raft correctness.

## What the project does

Clients can read, write, and delete key-value records through an HTTP API. A request can be sent to any node. A follower redirects requests to the known leader; the leader replicates writes through the Raft log and replies after the write reaches the required commit/apply stages. Reads use a current-term quorum confirmation before returning data. If a safe read cannot be completed, the service fails closed rather than returning an unconfirmed value.

The implementation includes:

- Raft terms, leader election, voting, AppendEntries replication, and log commit.
- Stateful replicas (SER) that apply committed entries to a key-value state machine, and log-only replicas (LOR) that retain log entries without serving state-machine data.
- `RAFT`, `RAFT-DA`, and `ALO` experiment modes. `RAFT-DA` delays state-machine application by a configurable amount; `ALO` supports log-only replicas. These are configuration variants in this project, not separate consensus protocols.
- Memory, file-based, and RocksDB state-store choices.
- Snapshot creation, inspection, and installation support.
- Status, log, event, and metrics endpoints, including counters for Raft payload I/O and operation latency.
- Docker Compose profiles for three- and five-node clusters.
- PowerShell scripts for local cluster management, load generation, performance experiments, and crash-reliability tests.

## Architecture

The main request path is:

1. A client sends a `PUT`, `GET`, or `DELETE` request to a node.
2. A follower redirects the request to its known leader.
3. The leader records a write in its Raft log and replicates it to peers.
4. Once committed, the entry is applied to the leader's state machine and the write response is returned.
5. A read is served only after the leader confirms its authority with a quorum for the current term. If quorum confirmation times out, the API returns HTTP 503.

The primary implementation areas are:

- `src/main/java/com/raft/kv/api/`: key-value and Raft HTTP controllers.
- `src/main/java/com/raft/kv/core/`: Raft node behavior and scheduling.
- `src/main/java/com/raft/kv/model/`: protocol messages and result models.
- `src/main/java/com/raft/kv/storage/`: log, metadata, state-machine, and snapshot storage.
- `src/test/java/`: application and read-safety tests.

## Requirements

- Windows PowerShell (the supplied automation scripts are `.ps1` files).
- Java 21 and the included Maven Wrapper for local builds and tests.
- Docker Desktop with Docker Compose v2 for containerized deployments and experiments.
- Python 3 for generating SVG charts and HTML reports.

## Build and test

From this directory in PowerShell:

```powershell
.\mvnw.cmd test
.\mvnw.cmd package
```

The packaged application is written to `target/raft-kv-0.0.1-SNAPSHOT.jar`.

## Run a local cluster

Start a three-node local cluster in `RAFT` mode:

```powershell
.\start-cluster.ps1 -Count 3 -Mode RAFT -StateStore rocksdb
```

The script opens a PowerShell process for each node. Nodes use ports `8081` through `8083` for a three-node cluster; a five-node cluster uses ports `8081` through `8085`. The launcher assigns the first majority-sized set of nodes the SER role and the remaining nodes the LOR role.

The launcher defaults to `ALO`, so specify `-Mode RAFT` or `-Mode RAFT-DA` when that is the intended configuration. For example:

```powershell
.\start-cluster.ps1 -Count 3 -Mode RAFT-DA -ApplyDelayMs 10
```

Stop the manually launched local cluster with:

```powershell
.\stop-cluster.ps1
```

The optional `-Reset` switch on `start-cluster.ps1` removes the local `data/` directory before starting. Use it only when you intend to discard that local node data.

### Key-value API examples

```powershell
Invoke-RestMethod -Method Put -Uri "http://localhost:8081/kv/color?value=blue"
Invoke-RestMethod -Uri "http://localhost:8081/kv/color"
Invoke-RestMethod -Method Delete -Uri "http://localhost:8081/kv/color"
```

`GET /kv/{key}` returns the value when found. A missing key is reported as HTTP 404 with `found: false`. A write or safe read that cannot complete because quorum is unavailable returns HTTP 503. Requests sent to a follower are redirected to its known leader.

### Node inspection API

- `GET /raft/status`: node ID, role, term, leader, and replication/application status.
- `GET /raft/metrics`: operation, CPU, and Raft payload metrics.
- `GET /raft/log?from=1&limit=200`: a bounded view of log entries.
- `GET /raft/events`: recent node events.
- `GET /raft/snapshot/info`: snapshot metadata.

Raft peer-to-peer endpoints are under `/raft/vote`, `/raft/append`, and `/raft/install-snapshot`.

## Experiments

All experiment outputs are written to timestamped subdirectories under `results/`. Scripts use isolated Compose project names for their test clusters and clean up their own containers and volumes.

### Performance comparison

Run the performance matrix:

```powershell
.\run-experiments.ps1
```

The default matrix compares three modes (`RAFT`, `RAFT-DA`, and `ALO`), two cluster sizes (3 and 5 nodes), and two workload mixes (50% writes / 50% reads, and 5% writes / 95% reads). That is 12 conditions per trial. The default is 1,000 operations per condition, one trial, four load-generator workers, a Zipfian key distribution with exponent 0.99, a keyspace bound of 16 billion keys, 1 KiB values, RocksDB, 1 CPU and 512 MiB per node, and a 10 ms apply delay for `RAFT-DA`.

For more repetitions and a larger sample:

```powershell
.\run-experiments.ps1 -Operations 10000 -Repeats 3
```

The runner records operation successes/failures, read misses, throughput, p50/p95/p99 latency, separate read/write p95 latency, average process CPU, serialized Raft payload I/O, and disk usage. Each trial is retained in `results.csv`; `graphs.html` presents the generated charts.

The existing dataset at [results/experiment-20261202-130839](results/experiment-20261202-130839/) contains one trial for each of the 12 conditions and had zero failed operations. It is useful as a demonstration, but a single trial cannot estimate run-to-run variation or support statistically conclusive performance claims. The charts measure this implementation and are not a reproduction of an external paper.

### Raft crash-reliability experiment

Run the separate three-node crash-reliability test:

```powershell
.\run-raft-fault-test.ps1
```

By default, the script executes 100 acknowledged writes in each of five phases:

1. Baseline with all nodes available.
2. One stateful follower force-stopped while writes continue.
3. The follower restarted and caught up.
4. The leader force-stopped; the test polls for a stable replacement and measures time to the first successful write.
5. The former leader restarted and caught up; writes continue with the cluster restored.

It then reads back all acknowledged values, force-stops two of the three nodes, and checks that both a write and a quorum-confirmed read fail closed with HTTP 503. After restoring the nodes and waiting for catch-up, it verifies the acknowledged values again. Finally, it force-stops all three nodes, restarts them with their persistent test volumes, waits for a new leader, and verifies the values once more.

The full procedure produces 500 acknowledged writes per run. `-OperationsPerPhase` changes the number of writes per phase. To repeat the run three times, each run creates its own timestamped result directory:

```powershell
1..3 | ForEach-Object { .\run-raft-fault-test.ps1 -OperationsPerPhase 100 }
```

The three completed runs currently retained in the workspace are:

- [Trial 1 report](results/fault-tolerance-20261202-141434/fault-tolerance.html)
- [Trial 2 report](results/fault-tolerance-20261202-141802/fault-tolerance.html)
- [Trial 3 report](results/fault-tolerance-20261202-142018/fault-tolerance.html)

Across these trials, all 1,500 writes succeeded; both no-quorum checks returned HTTP 503 in every trial; and all 500 acknowledged values per trial were verified after recovery and after the full-cluster restart. Measured leader recovery times were approximately 716 ms, 741 ms, and 4,532 ms. The variation is important: these observations do not establish a failover-time guarantee.

Each run contains:

- `fault-tolerance.html` and `fault-tolerance.svg`: latency graph, phase summary, and event timeline.
- `fault-observations.csv`: individual writes and leader checks.
- `fault-events.csv`: node failures/rejoins, no-quorum checks, recovery, and integrity-verification events.
- `fault-summary.csv`: per-phase write counts, failures, latency summaries, and leader recovery time.

This test exercises crash-stop behavior and local persistent-volume recovery. It does not test network partitions, disk corruption, Byzantine faults, long-duration operation, concurrent client traffic during election, or independent physical hosts. It is reliability evidence for the tested configuration, not exhaustive proof or production certification.

## Interpreting results

The Docker experiments run on one host. CPU and memory are constrained per container, so a five-node cluster receives more aggregate resources than a three-node cluster. The load generator samples a large Zipfian keyspace rather than preloading 16 billion records; read misses are expected and reported. Raft payload I/O counts serialized JSON bodies and does not include TCP/IP or HTTP headers.

Use the same node limits, operation count, repeat count, state store, and apply delay when comparing modes. Check that failed operations are zero before interpreting throughput or latency. Report all trials, including failures and high-variance runs. See [EXPERIMENTS.md](EXPERIMENTS.md) for additional methodology and [DEFENSE.md](DEFENSE.md) for the presentation script.
