# Gossip Broadcast

A fault-tolerant, batched broadcast system written in Go and tested with
[Maelstrom](https://github.com/jepsen-io/maelstrom). The project implements the
Fly.io distributed-systems broadcast challenges, progressing from local storage
to multi-node propagation, partition recovery, and message-efficient fan-out.

## What it does

Each Maelstrom node runs an independent copy of the program and maintains its
own deduplicated set of integer values. When a client submits a new value, the
receiving node:

1. Stores the value locally.
2. Adds it to a pending batch.
3. Flushes when the batch reaches 4 values or its oldest value has waited 500 ms.
4. Sends the immutable batch concurrently to every other server node.
5. Retries each destination independently until it acknowledges the batch.

Replicas store received values without forwarding them again, preventing
replication loops and duplicate fan-out.

```text
client broadcast
      │
      ▼
store and deduplicate
      │
      ▼
batch: 4 values or 500 ms
      │
      ├────► node n1 ────► replicate_ok
      ├────► node n2 ────► replicate_ok
      └────► node ... ───► replicate_ok
                 │
                 └── retry with exponential backoff on failure
```

## Why batching matters

With 25 nodes, a single value needs 24 point-to-point deliveries. An
acknowledged RPC uses one request and one response, producing 48 server messages
per broadcast. Because roughly half the workload operations are reads, the
unbatched lower bound is approximately 24 server messages per operation—above
Challenge 3e's limit of 20.

Batching amortizes that cost:

```text
4 values sent separately: 4 × 48 = 192 server messages
4 values sent as one batch:        48 server messages
```

An initial 200 ms batching window produced excellent latency but only reduced
server traffic to 22.15 messages/op because broadcasts were spread across 25
independent origin nodes. Increasing the maximum wait to 500 ms created larger
batches while preserving enough latency headroom.

## Challenge 3e results

Test configuration:

```text
nodes:       25
duration:    20 seconds
rate:        100 operations/second
latency:     100 ms/message
batch size:  4 values
batch wait:  500 ms maximum
```

| Metric | Required | Measured |
| --- | ---: | ---: |
| Server messages/op | `< 20` | `15.41` |
| Median stable latency | `< 1000 ms` | `527 ms` |
| Maximum stable latency | `< 2000 ms` | `624 ms` |
| Correctness | valid | valid |
| Never read | `0` | `0` |
| Duplicated | none | none |

The partition test also completed successfully with `valid: true`, confirming
that batches eventually propagate after the network heals.

## Reliability model

- **Acknowledged replication:** internal batches use `SyncRPC` and wait for
  `replicate_ok`.
- **Independent retries:** one unavailable destination does not block successful
  destinations.
- **Exponential backoff with jitter:** retries start at 100 ms and are capped at
  1 second.
- **Idempotent storage:** duplicate or retried values are ignored by the local
  set.
- **Thread safety:** reads and writes to local records are protected by an
  `RWMutex`.

## Running locally

### Requirements

- Go
- Java
- A downloaded Maelstrom release

Build the binary:

```bash
go build -o ~/go/bin/maelstrom-broadcast .
```

Run the final efficiency challenge from the Maelstrom directory:

```bash
./maelstrom test \
  -w broadcast \
  --bin ~/go/bin/maelstrom-broadcast \
  --node-count 25 \
  --time-limit 20 \
  --rate 100 \
  --latency 100
```

Verify recovery from network partitions:

```bash
./maelstrom test \
  -w broadcast \
  --bin ~/go/bin/maelstrom-broadcast \
  --node-count 5 \
  --time-limit 20 \
  --rate 10 \
  --nemesis partition
```

Maelstrom stores reports under its `store/` directory. Run `maelstrom serve` to
inspect histories, message diagrams, and performance graphs.

## Project structure

```text
main.go       program setup and Maelstrom event loop
handlers.go   broadcast, replicate, read, and topology handlers
broadcast.go  deduplication, batching, and concurrent fan-out
retry.go      acknowledged replication and retry policy
protocol.go   typed JSON request and response bodies
```

For the graph and topology tradeoffs considered during development, see
[TOPOLOGY_DESIGN.md](./TOPOLOGY_DESIGN.md).

## Main lessons

- Membership, topology, and forwarding rules are separate design decisions.
- Deduplication prevents infinite propagation but does not guarantee efficiency.
- Graph diameter affects latency; graph degree affects per-node load.
- Topology alone cannot beat the `N - 1` useful-delivery lower bound.
- Batching trades a bounded amount of latency for fewer network messages.
- An RPC acknowledgement confirms delivery; accepting a client request only
  confirms that local processing began.

## References

- [Fly.io Distributed Systems Challenges](https://fly.io/dist-sys/)
- [Challenge 3e: Efficient Broadcast, Part II](https://fly.io/dist-sys/3e/)
- [Maelstrom](https://github.com/jepsen-io/maelstrom)
