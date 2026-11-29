# distributed-consistency-test-harness

A pluggable Python/Pytest fault-injection and invariant-verification harness for testing strong consistency in distributed systems.

`distributed-consistency-test-harness` validates **safety**, **monotonicity**, and **bounded recovery** under real kernel-level network failures (`iptables` asymmetric partitions and `tc netem` packet loss). Shipped with a 3-node `etcd` cluster as the reference System Under Test (SUT), its adapter interface can be swapped to verify any strongly consistent distributed store.

---

## Architecture

```text
+-------------------------------------------------------------------+
|                        Pytest Test Suite                          |
|   tests/test_split_brain.py    |     tests/test_negative.py       |
+---------------+----------------+-----------------+----------------+
                |                                  |
        +-------v--------+                 +-------v--------+
        | WorkloadDriver |                 | FaultController|
        | (asyncio R/W)  |                 | (Docker SDK)   |
        +-------+--------+                 +-------+--------+
                |                                  |
        +-------v--------+                         | iptables / tc netem
        |  SUT Adapter   | (Swappable ABC)         |
        |  (EtcdAdapter) |                         |
        +-------+--------+                         |
                | HTTP/JSON                        |
                v                                  v
+-------------------------------------------------------------------+
|          3-Node Docker Cluster (172.28.0.11 - .13)                |
|            [ etcd1 ]  <---->  [ etcd2 ]  <---->  [ etcd3 ]        |
+-------------------------------------------------------------------+
                |
                v
+-------------------------------------------------------------------+
|  artifacts/history.jsonl  +  artifacts/faults.jsonl               |
|           |                                                       |
|           +---> InvariantOracle (Safety, Monotonicity, SLA)       |
|           +---> Pytest Failure Hook -> artifacts/triage_*.md      |
+-------------------------------------------------------------------+
```
---

## Quickstart

**Prerequisites:** Docker Desktop, `uv`, and `make`.

```bash
# 1. Install Python dependencies
uv sync

# 2. Build and boot the 3-node etcd cluster
make up
make health

# 3. Run the chaos test suite (leader isolation, asymmetric partition, packet loss)
make test

# 4. Run the negative-verification demo to see an automated failure triage report
make demo-failure

# 5. Tear down the cluster
make down
```


---

## Scaling to Production

This repository is a single-host reference implementation designed for fast local iteration. Scaling the same architecture to validate production distributed systems (5–7+ nodes, multi-AZ deployments, high-throughput workloads) requires evolving five components while addressing two core distributed-testing constraints.

### Component Scaling Matrix

| Component | Local V1 (This Repo) | Production / Scaled Architecture |
| :--- | :--- | :--- |
| **SUT Topology** | 3 local Docker containers on a single bridge subnet (`172.28.0.11–.13`) sharing host CPU/disk. | Ephemeral multi-node Kubernetes clusters or dedicated VMs provisioned via Terraform/Helm across real availability zones to eliminate host resource contention. |
| **Fault Injection (`FaultController`)** | Local Docker SDK `exec_run` invoking `iptables` and `tc netem`. | Abstract behind a `FaultBackend` interface supporting **Chaos Mesh** (Kubernetes CRDs), **eBPF** network/syscall filters, or a lightweight gRPC/SSH chaos agent per node. |
| **Workload (`WorkloadDriver`)** | Single-process Python `asyncio` workers bound by one CPU core and local ephemeral ports. | Horizontally scaled worker fleet (containerized Python/Go workers or k6/Locust) coordinated by a controller, emitting sharded operation logs. |
| **History & Triage** | Local JSONL files (`artifacts/*.jsonl`) loaded fully into memory; 15-line container log tails. | Stream operation histories to object storage (S3/GCS in Parquet) or ClickHouse/BigQuery; correlate test windows with centralized logs (Loki/Elasticsearch) and metrics (Prometheus). |
| **CI/CD Strategy** | Serial Pytest runs (~40s). | **Two-tier pipeline:** fast, deterministic chaos tests running in parallel namespaces on every PR, paired with nightly/weekly seeded randomized soak tests (Jepsen-style nemesis fuzzing). |

### Hard Distributed-Testing Constraints at Scale

1. **Clock Skew & Real-Time Ordering**
   - `assert_monotonic_revisions()` currently relies on `prev.end_ts < curr.start_ts` using `time.time()`. This is exact on a single host because all async workers share one OS clock.
   - Across distributed workload generators, NTP drift (even 5–20ms) introduces false-positive consistency violations. At scale, either funnel strict-ordering checks through a single-clock coordinator, apply a bounded clock-skew uncertainty margin ($\pm \epsilon$), or switch to **causal/dependency-graph verification** (e.g., Elle) that proves anomalies via data dependencies rather than wall-clock timestamps.

2. **Oracle Verification Complexity**
   - Validating global monotonic revisions runs in $O(N \log N)$ and scales easily to millions of operations.
   - For systems that do *not* expose a global monotonic revision (e.g., Dynamo-style stores or custom storage engines), full linearizability checking (e.g., Porcupine/Knossos) is NP-complete. Production harnesses mitigate this by **partitioning histories per key**, capping concurrent in-flight operations per key, and bounding window sizes.

3. **Blast Radius & Dead-Man's Switches**
   - Local V1 relies on Python `finally:` blocks and Pytest teardown (`heal_all()`) to remove `iptables`/`tc` rules. If the test runner crashes (`SIGKILL`), rules remain orphaned inside containers.
   - Production fault injection requires **TTL-bounded fault leases** (e.g., a node-side timer or Chaos Mesh duration spec) so injected partitions automatically self-heal even if the orchestrator dies mid-test.
   


---

## Swapping in Another SUT

Implement `DistributedStoreAdapter` in `src/harness/adapters/base.py` (`put`, `get`, `cluster_status`, `get_leader`, `close`) and log operations via `HistoryLogger`. The workload driver, fault controller, invariant oracle, and triage hook require zero changes.