# Seven-minute project defense

The measurements below are from `results/experiment-20261202-130839`: 1,000 operations per condition, one trial, and zero failed operations in all 12 conditions. They are useful for demonstrating the workflow, but one trial is not enough to claim statistical significance; run at least three repeats before presenting stable trends.

## 0:00–0:45 — Problem and goal

Hello. This project is a replicated key-value store built around the Raft consensus algorithm. The problem it addresses is keeping a key-value service available and consistent when individual nodes fail. The project implements the service API, leader election, log replication, state-machine application, and persistent storage, then compares three configurations under controlled workloads.

The main question for this evaluation is how replication mode, cluster size, and read/write mix affect throughput, tail latency, CPU use, network payload, and storage.

## 0:45–1:40 — Architecture and safety

Clients send PUT, DELETE, and GET requests to any node. A follower redirects requests to the known leader. The leader records writes in its Raft log and replies only after the write reaches the required commit and apply stages.

Reads are also guarded: before returning a value, a leader confirms its authority with a majority in the current term. If the majority is unavailable, the read fails rather than returning potentially stale data. Log-only replicas do not serve reads. These checks are covered by focused automated tests.

## 1:40–2:30 — Compared modes

The experiment compares three modes. `RAFT` is the stateful replicated baseline. `RAFT-DA` uses the same consensus path but delays application of committed entries by a configurable amount; the default experiment setting is 10 milliseconds per entry. Commit and replication continue independently of the delayed apply worker. `ALO` allows log-only replicas, which retain replicated log entries without applying them to a key-value state machine.

The modes are exposed as runtime configuration, so the same application image and workload can be used for all comparisons.

## 2:30–3:20 — Controlled deployment

Docker Compose defines 3-node and 5-node clusters. Every container receives the same CPU and memory limit—by default, one CPU and 512 MiB. The experiment runner starts one configuration at a time, waits for leader election, runs the test, records metrics, and cleans up only its own containers and volumes.

These are per-node limits, so the five-node cluster has a larger total resource budget than the three-node cluster. All containers share one host; the results measure a controlled local deployment, not performance across separate physical machines.

## 3:20–4:15 — Workload and method

The load generator draws keys from a Zipfian distribution over a 16-billion-key keyspace, uses 1 KiB values, and runs two operation mixes: 50 percent writes and 50 percent reads, then 5 percent writes and 95 percent reads. The keyspace bound is not a preloaded dataset, so read misses are counted and reported.

The runner records each trial separately. For defensible conclusions, I would repeat every condition with the same operation count, resource limits, state store, and apply delay rather than hide variation in a single average. Before discussing performance, I check that failed operations are zero.

## 4:15–5:45 — Graphs and findings

The first graph shows throughput. In the measured 3-node, 50/50 write/read condition, throughput was 38.4 operations per second for RAFT, 36.1 for RAFT-DA, and 38.3 for ALO. This dataset has one trial per condition, so it cannot estimate trial-to-trial variation; I would repeat the runs before claiming a stable difference.

The read and write p95 graphs separate the user-visible latency of each operation type. In particular, RAFT-DA's apply delay should be visible in write latency because writes are acknowledged after apply. The read latency graph also includes the majority-confirmation step.

For that same condition, read p95 was 270.48, 200.47, and 222.47 milliseconds, and write p95 was 276.19, 323.98, and 207.45 milliseconds for RAFT, RAFT-DA, and ALO respectively. The CPU graph reports average process CPU utilization against the sum of the configured node CPU limits. The Raft payload graph sums serialized JSON sent and received by the nodes; it excludes protocol headers and transport overhead. The disk graph sums log, state-store, and snapshot bytes after each workload.

This one trial suggests the delayed-apply configuration had a higher write tail latency in this condition; it does not establish a general result. I compare both cluster sizes and both workload mixes, and repeated trials are needed to assess variation.

## 5:45–6:30 — Reliability and limitations

The safety tests check successful quorum reads, read timeout without a majority, log-only read rejection, and delayed application. The experiment CSV preserves failures so a high throughput result cannot conceal rejected operations.

Three runs each wrote 500 acknowledged keys; all 1,500 writes succeeded. With two of three nodes down, both writes and quorum-confirmed reads returned HTTP 503. All 500 values were checked after quorum recovery and again after SIGKILL/restart of the full cluster with persistent volumes. Leader recovery ranged from 716 to 4,532 ms, illustrating variability rather than an SLA. The [first report](./results/fault-tolerance-20261202-141434/fault-tolerance.html), [second report](./results/fault-tolerance-20261202-141802/fault-tolerance.html), and [third report](./results/fault-tolerance-20261202-142018/fault-tolerance.html) show graphs, events, and raw data. This supports crash-fault behavior only, not production-reliability proof.

The reliability suite exercises crash-stop and process-restart cases; it does not test network partitions, disk corruption, Byzantine behavior, long-duration operation, concurrent client traffic during failover, or independent hosts. Other limitations are that the nodes share one host, the keyspace is sparse rather than preloaded, payload bytes are not full wire bytes, and the article was not supplied. Therefore, these are measurements of this implementation, not claims to reproduce an external paper or prove production reliability.

## 6:30–7:00 — Conclusion

To conclude, the project combines a functioning Raft key-value backend, safety checks, configurable delayed apply, Docker deployments at two cluster sizes, and a repeatable workload and measurement pipeline. The graphs make the trade-offs visible in throughput, tail latency, CPU, payload I/O, and disk usage. The source, experiment CSV, and chart files let the evaluation be rerun and checked. Thank you; I’m happy to answer questions.

## Demonstration commands

```powershell
.\mvnw.cmd package
.\start-cluster.ps1 -Count 3 -Mode RAFT-DA -ApplyDelayMs 10
.\load-generator.ps1 -BaseUrl http://localhost:8081
.\run-experiments.ps1 -Operations 10000 -Repeats 3
```

## Measured results reference

The generated [graphs](./results/experiment-20261202-130839/graphs.html) and `results.csv` contain the measurements summarized here. Values are one trial each.

| Mode | Nodes | Write/read | Ops/s | Read p95 ms | Write p95 ms |
|---|---:|---:|---:|---:|---:|
| RAFT | 3 | 50/50 | 38.4 | 270.48 | 276.19 |
| RAFT | 3 | 5/95 | 46.1 | 189.37 | 199.65 |
| RAFT | 5 | 50/50 | 32.5 | 275.48 | 234.31 |
| RAFT | 5 | 5/95 | 41.1 | 196.85 | 269.19 |
| RAFT-DA | 3 | 50/50 | 36.1 | 200.47 | 323.98 |
| RAFT-DA | 3 | 5/95 | 48.1 | 188.54 | 282.59 |
| RAFT-DA | 5 | 50/50 | 36.1 | 264.61 | 301.58 |
| RAFT-DA | 5 | 5/95 | 40.3 | 200.36 | 295.96 |
| ALO | 3 | 50/50 | 38.3 | 222.47 | 207.45 |
| ALO | 3 | 5/95 | 48.3 | 185.70 | 198.40 |
| ALO | 5 | 50/50 | 32.2 | 306.55 | 285.38 |
| ALO | 5 | 5/95 | 42.1 | 196.10 | 275.36 |
