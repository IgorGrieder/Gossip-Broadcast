# Broadcast Topology Design Notes

## Challenge 3e constraints

The test uses 25 server nodes, approximately 100 ms of network latency per
message, and a roughly 50/50 mix of broadcast and read operations.

The implementation must achieve:

- Fewer than 20 server messages per operation.
- Median stable latency below 1 second.
- Maximum stable latency below 2 seconds.
- Eventual delivery after temporary network partitions.

## Membership is not topology

After Maelstrom initializes a node, `NodeIDs()` provides the complete server
membership. The program does not need to know the server count at compile time.

Every node can sort the same membership list and independently derive the same
topology:

```text
members = sorted(NodeIDs())
N       = length(members)
```

This works when the size is unknown before startup but stable after
initialization. A cluster where nodes dynamically join and leave would also
need a membership protocol so that nodes agree on the current membership.

## The per-value message lower bound

In a point-to-point network, one value must be delivered to the other `N - 1`
nodes. For 25 nodes, that requires at least 24 useful deliveries.

The current reliable replication uses one request and one acknowledgement per
delivery:

```text
24 requests + 24 acknowledgements = 48 messages per broadcast
```

Because approximately half the workload operations are broadcasts:

```text
48 messages per broadcast × 0.5 ≈ 24 server messages per operation
```

Therefore, changing only the graph cannot satisfy the limit of fewer than 20
messages per operation while every value still uses a separate acknowledged
RPC. Challenge 3e also requires changing the unit of communication, for example
by sending several values in one acknowledged batch.

## Star topology

Choose a deterministic center, such as the first node in the sorted membership:

```text
center = members[0]
```

Example:

```text
        n1
         |
n2 ---- n0 ---- n3
         |
        n4
```

Forwarding behavior:

- A client broadcast received by the center is sent to every leaf.
- A client broadcast received by a leaf is sent to the center.
- The center forwards a value received from one leaf to the other leaves.
- A leaf receiving a value from the center stores it without forwarding it.

Properties:

```text
edges          = N - 1
diameter       = 2 hops
center degree  = N - 1
leaf degree    = 1
```

With 100 ms network latency, the farthest useful path is approximately 200 ms
before batching delay.

Advantages:

- Minimum edge count for a connected graph.
- Very low propagation latency.
- The center sees the whole workload and can create effective batches.
- Simple forwarding responsibilities.

Disadvantages:

- Center traffic and connections grow linearly with the cluster size.
- A partition involving the center delays most propagation.
- The center is a bottleneck in a much larger cluster.

The star is attractive for challenge 3e because there are only 25 stable nodes
and the latency limits are strict.

## Balanced binary tree

Assign every sorted node an index. For a node at index `i`, derive its
relationships using:

```text
parent(i)      = floor((i - 1) / 2)
leftChild(i)   = 2i + 1
rightChild(i)  = 2i + 2
```

Indices outside `[0, N)` are ignored.

Example:

```text
          n0
       /      \
     n1        n2
    /  \      /  \
  n3   n4   n5   n6
```

Forwarding behavior:

- A node stores a newly seen value.
- It forwards that value to every tree neighbor except the sender.
- A value originating at a leaf travels upward and then down other branches.
- Duplicate detection protects against retries and repeated delivery.

Properties:

```text
edges          = N - 1
maximum degree = 3
height         = O(log N)
diameter       = O(2 log N)
```

For 25 nodes, the longest leaf-to-leaf path is roughly eight hops, or about
800 ms of network delay before batching and scheduling delays.

Advantages:

- Per-node connection count remains bounded as the cluster grows.
- Replication work is distributed across the cluster.
- Propagation latency grows logarithmically instead of linearly.

Disadvantages:

- More relay logic than the star.
- A failed edge near the root temporarily isolates a large subtree.
- Waiting to build a new batch at every hop can violate the latency target.

A tree is a stronger choice when the server count may become large and a star
center cannot handle `O(N)` load. For challenge 3e, it has less latency margin
and is more complex than a star.

## Bidirectional ring

For a node at sorted index `i`:

```text
previous(i) = (i - 1 + N) mod N
next(i)     = (i + 1) mod N
```

Properties:

```text
edges          = N
degree         = 2
diameter       = floor(N / 2)
```

For 25 nodes, the farthest server is 12 hops away:

```text
12 hops × 100 ms = approximately 1.2 seconds
```

This is already above the median latency target before batching delay. A
unidirectional ring is worse: its longest path is 24 hops, or approximately
2.4 seconds.

Advantages:

- Constant degree and evenly distributed work.
- Simple neighbor calculation.

Disadvantages:

- Latency grows linearly with the cluster size.
- The challenge 3e latency limits leave insufficient margin.
- Partitions can interrupt the ring's paths.

The ring is not a strong candidate for challenge 3e.

## Ring topology versus ring buffer

A ring topology describes which nodes communicate. A ring buffer is bounded
local storage. A ring buffer could temporarily accumulate a batch, but
overwriting a value that has not been acknowledged would violate eventual
delivery. Pending values must be retained until delivery is confirmed or an
anti-entropy process can recover them.

## Batching

Batching amortizes network-message overhead across several broadcast values:

```text
Eight separate acknowledged deliveries:
8 requests + 8 acknowledgements = 16 network messages

One acknowledged batch containing eight values:
1 request + 1 acknowledgement = 2 network messages
```

Batching introduces a latency tradeoff. If a batch interval is `T`, a newly
received value may wait up to `T` before transmission.

For a two-hop star where both stages use a 200 ms batch interval:

```text
maximum batching wait ≈ 2 × 200 ms
network delay          ≈ 2 × 100 ms
estimated total        ≈ 600 ms
```

This leaves room below the one-second median and two-second maximum targets.
Exact results still require testing because scheduling, workload distribution,
timeouts, retries, jitter, and partitions affect the observed values.

Pending batches should be retained per destination until acknowledged. Failed
destinations can retry independently without forcing successful destinations
to receive the same retry.

## Final direction

A per-value star experiment achieved low latency but remained above the message
target because every value still required 24 acknowledged deliveries. The final
implementation instead retained origin-only full fan-out and changed the unit
of replication from one value to a batch:

1. Each origin stores and queues its client broadcasts.
2. It flushes at 4 values or after a maximum wait of 500 ms.
3. It sends the immutable batch concurrently to every other server.
4. Each destination stores values without forwarding them again.
5. Each failed destination retries independently until acknowledgement.

The 500 ms window was selected experimentally. A 200 ms window produced 22.15
server messages/op because traffic was divided among 25 origin batchers. At
500 ms, the same design achieved 15.41 server messages/op, 527 ms median stable
latency, and 624 ms maximum stable latency while remaining correct.

The star and balanced-tree alternatives remain useful design options for
different workload distributions and larger cluster sizes; they were not needed
to satisfy this fixed challenge once batching provided enough amortization.
