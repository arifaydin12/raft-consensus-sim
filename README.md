# raft-consensus-sim

![C++20](https://img.shields.io/badge/C%2B%2B-20-blue.svg)
![Zero Dependencies](https://img.shields.io/badge/Dependencies-Zero-brightgreen.svg)
![Tests](https://img.shields.io/badge/Tests-7%2F7%20Passing-brightgreen.svg)
![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)

A deterministic **Raft Distributed Consensus Engine**, **Fault-Injection Network Simulator**, and **Automated Safety Invariant Verifier** written from scratch in **C++20** with zero external dependencies.

`raft-consensus-sim` decouples the pure Raft state machine from blocking sockets, enabling deterministic replay of split-brain network partitions, packet drops, message reordering, and node crash/restart cycles while checking Raft's four formal safety invariants at **every single simulation tick** and exporting vector SVG cluster timelines directly from live runs.

---

## Architecture Overview

![raft-consensus-sim Architecture](docs/images/architecture.svg)

```mermaid
flowchart LR
    Node["RaftNode (Follower / Candidate / Leader)"] -->|outbound RPCs| Net["Fault-Injection Network"]
    Net -->|drop / delay / partition| Node
    Node -->|committed entries| KV["Replicated KVStateMachine (SET / DEL / NOOP)"]
    Net -->|per-tick snapshots| Oracle["4-Invariant Safety Oracle"]
    Oracle -->|trace events| SVG["SVG Timeline Exporter"]
```

---

## Live Split-Brain Partition & Recovery Trace

The diagram below was **generated directly by `./build/raft_sim --scenario split-brain`** (seed `20261129`, 5 nodes):

![5-Node Split-Brain Partition and Recovery Trace](docs/images/split_brain_trace.svg)

What happens in this simulation (`205` ticks, `473` RPCs sent, `107` dropped):
1. **Initial Election (`t=19`):** `Node 4` wins election in **Term 1 (`T1`)** and commits baseline entries (`SET cluster_status healthy`, `SET epoch 1`).
2. **Network Partition (`t=70`):** The network splits into minority `{Node 4, Node 0}` and majority `{Node 1, Node 2, Node 3}`. An uncommitted write sent to isolated `Node 4` (`SET split_brain stale_minority`) **cannot reach quorum** and never commits.
3. **Majority Failover (`t=109`):** `Node 3` wins election in **Term 3 (`T3`)** across the majority partition and commits `SET epoch 2` and `SET recovered true`.
4. **Partition Heal (`t=160`):** When connectivity is restored, `Node 4` receives `T3` `AppendEntries`, immediately steps down to `Follower`, discards its uncommitted minority suffix, and all 5 nodes converge to identical state (`log=6`, `commit=6`, `applied=6`).

---

## Implemented Raft Protocol Mechanics

| Feature | Implementation | File(s) |
| :--- | :--- | :--- |
| **Leader Election & Term Guard** | Randomized election timeouts, single-vote-per-term persistence, immediate step-down on higher term | [`node.hpp`](include/raft/node.hpp), [`node.cpp`](src/node.cpp) |
| **Up-to-Date Log Restriction** | Section 5.4.1 comparison `(last_log_term, last_log_index)` rejecting stale candidates | [`node.cpp`](src/node.cpp) |
| **Log Replication & Fast Backtrack** | `AppendEntries` consistency check returning `(conflict_term, conflict_index)` for rapid log alignment | [`node.cpp`](src/node.cpp) |
| **Indirect Prior-Term Commit Safety** | Leaders only advance `commitIndex` for current-term entries (Section 5.4.2) + leader `NOOP` on election | [`node.cpp`](src/node.cpp) |
| **Fault-Injection Network** | Symmetric/asymmetric partitions, stochastic packet drop, delivery latency jitter, node crash/restart | [`simulator.hpp`](include/raft/simulator.hpp), [`simulator.cpp`](src/simulator.cpp) |
| **Per-Tick Safety Oracle** | Verifies **Election Safety**, **Log Matching**, **Leader Completeness**, and **State Machine Safety** | [`simulator.cpp`](src/simulator.cpp) |
| **SVG Timeline Exporter** | Merges contiguous `(role, term)` intervals into vector cluster timelines with partition/heal markers | [`svg_trace.hpp`](include/raft/svg_trace.hpp), [`svg_trace.cpp`](src/svg_trace.cpp) |

---

## Build, Test & Simulation

Requires a C++20 compiler (`clang++` or `g++`) and GNU `make`. Zero external libraries are needed.

```bash
# Build simulator CLI, tests, and benchmark binaries
make all

# Run the 7 deterministic Raft protocol, split-brain, and chaos fuzz test suites
make test

# Run UndefinedBehaviorSanitizer (macOS) or AddressSanitizer + UBSan (Linux)
make test-san

# Run scaling & packet-loss benchmark
make bench
```

### Generating Custom Fault Scenarios & SVG Traces

```bash
# Run 5-node split-brain scenario and export SVG timeline
./build/raft_sim --scenario split-brain --nodes 5 --seed 20261129 --svg docs/images/split_brain_trace.svg

# Run leader crash + recovery scenario
./build/raft_sim --scenario leader-crash --nodes 5 --seed 20261129

# Run 20% packet-loss resilience scenario
./build/raft_sim --scenario packet-loss --nodes 5 --seed 20261129
```

---

## Test Coverage

[`tests/test_raft.cpp`](tests/test_raft.cpp) enforces all four formal Raft safety invariants on every tick across 7 deterministic suites:
1. **Initial Election & Single-Leader Safety** (exactly 1 leader elected per term).
2. **Replicated KV State Machine Convergence** (`SET` / `DEL` convergence across all 5 nodes).
3. **Split-Brain Partition & Minority Rejection** (stale minority writes never commit and are overwritten on heal).
4. **Leader Crash & Restart Catch-Up** (restarted node replays and converges with successor's log).
5. **Section 5.4.1 Up-to-Date Log Check** (rejects `RequestVote` from a higher-term candidate with an older log term).
6. **Multi-Seed Chaos Fuzzing** (10 seeds with `15%` packet drop, variable RPC delay, mid-run partitions, and leader crashes).
7. **SVG Timeline Export Verification** (validates generated SVG structure and `PARTITION`/`HEAL` annotations).

---

## Benchmark Results

![raft-consensus-sim Benchmark Results](docs/images/benchmark.svg)

Measured on **Apple Silicon (arm64, Apple clang 16.0.0, `-O2`)** with 200 client `SET` proposals per run:

| Cluster | Packet Drop | Election Time | Committed | Total RPCs | Wall Time | Safety Oracle |
| :--- | ---: | ---: | ---: | ---: | ---: | :---: |
| **3-Node** | 0% | 16 ticks | 201 / 200 | 856 | 0.41 ms | OK |
| **5-Node** | 0% | 19 ticks | 201 / 200 | 1,712 | 0.69 ms | OK |
| **7-Node** | 0% | 17 ticks | 201 / 200 | 2,586 | 0.87 ms | OK |
| **5-Node** | 10% | 19 ticks | 201 / 200 | 1,620 | 0.59 ms | OK |
| **5-Node** | 25% | 19 ticks | 201 / 200 | 1,491 | 0.59 ms | OK |

*(Note: `201/200` committed entries reflects the 200 client commands plus the leader's initial `NOOP` barrier entry.)*

---

## License

MIT License — see [`LICENSE`](LICENSE).

