# Event Broker (Python, gRPC, Protobuf)

A small distributed message broker I built to learn how systems like Kafka work. Producers send messages to a broker, the broker stores them, and consumers read them in order. Three nodes run together, elect a leader, and copy every confirmed message to a second node, so messages survive the leader crashing.

**Stack:** Python, gRPC, Protobuf

## What it does

- **Ring buffer queue:** a fixed-size circular queue, so memory use is bounded and a full broker pushes back on producers.
- **Batched publishing:** many messages per gRPC call.
- **Write-ahead log:** every message is appended to a file before it is confirmed, so a restarted node recovers its messages.
- **Leader election (simplified Raft):** three nodes vote, and one becomes leader.
- **Replication:** the leader copies each batch to followers and confirms only after 2 of 3 nodes have it.

## Architecture

```
            producer
               |
               v
        +-------------+   heartbeats / votes / AppendEntries (gRPC)
        |   LEADER    | <------------------------------------+
        | ring buffer |                                      |
        |  disk log   | ------> +-------------+   +-------------+
        +-------------+         | FOLLOWER 2  |   | FOLLOWER 3  |
                                | ring buffer |   | ring buffer |
                                |  disk log   |   |  disk log   |
                                +-------------+   +-------------+

A batch is confirmed once the leader and at least 1 follower have saved it (2 of 3).
```

Ports: node 1 = 50051, node 2 = 50052, node 3 = 50053.

## How to run

```powershell
git clone https://github.com/nileenasaji1-bot/event-broker.git
cd event-broker
python -m venv venv
.\venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

Start the three nodes, one per terminal (activate the venv in each):

```powershell
python server.py 1
python server.py 2
python server.py 3
```

Wait for one node to print `I am the LEADER`. Then, in a 4th terminal:

```powershell
python cluster_test.py put    # sends 100 messages, prints CONFIRMED 100
```

Press Ctrl+C in the leader's terminal, wait for a new `I am the LEADER` line, then:

```powershell
python cluster_test.py get    # returns all 100 messages from the new leader
```

To start fresh, stop the nodes and delete `broker1.log`, `broker2.log` and `broker3.log`.

Regenerate the Protobuf code (only if you edit `broker.proto`):

```powershell
python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. broker.proto
```

## Demo: kill the leader

1. Three nodes start and Node 1 becomes leader.
2. `put` sends 100 messages and prints `CONFIRMED 100 messages`.
3. Ctrl+C kills the leader.
4. Another node wins the election.
5. `get` returns all 100 messages, `msg-0` to `msg-99`, in order.

![demo](docs/demo.png)

## Benchmarks

Machine: AMD Ryzen 3 5300U (2.6 GHz), 8 GB RAM, SSD, Windows. Everything ran on one laptop (localhost), with 100-byte messages.

| Setup | Messages/sec | Test size |
|---|---|---|
| In-memory queue, no network | ~1,000,000 | 200,000 |
| gRPC, one message per call | 719 | 20,000 |
| gRPC, batches of 100 | 66,142 | 20,000 |
| gRPC, batches of 100, disk log | 8,724 | 200 |
| 3-node cluster, replicated, batches of 100 | 16,202 (median of 3 runs) | 2,000 |

- **Batching made gRPC about 92x faster** (719 to 66,142 msg/sec), because each call has a fixed cost.
- The test sizes differ between rows, so compare them roughly, not exactly.
- **Failover time:** about 4-5 seconds from killing the leader to a new leader (3 runs, stopwatch).

These are single-laptop results, with all nodes sharing one CPU and disk. They are not a comparison with Kafka.

## Limitations and what I'd improve

This is a simplified Raft, built for learning.

- A follower that was down misses the messages sent meanwhile. Real Raft fixes this with log indexes and catch-up.
- Consumes are not replicated, so after a failover, already-consumed messages can reappear.
- A batch that fails to reach a majority is not confirmed, but the leader keeps its own copy.
- The server handles one request at a time, because the ring buffer is not thread-safe.
- Election timeouts are slower than production Raft, so the failover can be watched.
- The cluster has a fixed size of 3 nodes, with no membership changes.

## Files

| File | Purpose |
|---|---|
| `ring.py` | fixed-size ring buffer |
| `log.py` | append-only disk log |
| `broker.py` | queue plus log |
| `raft.py` | leader election and replication |
| `server.py` | gRPC server for one node |
| `broker.proto` | message definitions |
| `cluster_test.py` | put / get demo |
| `bench*.py` | benchmarks |