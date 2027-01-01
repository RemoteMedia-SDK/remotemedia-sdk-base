## Why

A node often needs work done by another node and the result back: a dialog node asks a worker node that looks something up, and goes on when the answer arrives. Today a manifest cannot say so. Any circle of connections is refused, so the worker has to live inside the asking node, where it has no queue, no telemetry, no stop and no placement of its own.

## What Changes

- A connection can carry `"back": true`: it hands results back to a node that comes earlier.
- Such a connection is left out of the order of the nodes, of the circle check and of the search for sources and sinks. It delivers like any other connection: ports, taps, intercepts, stops, participant identity and telemetry are the same.
- It never waits for a full queue. The frame is refused, counted as a drop and reported as an error of the target, so a circle cannot deadlock.
- A session whose input has ended first finishes the work under way, including what still comes back, and then ends as usual.
- An unmarked circle is still refused; the error now names the circle and the mark.
- Executors that run every node once, and gRPC `StreamPipeline` sessions, refuse a marked manifest.
- Manifests without the mark behave and serialize as before.

## Capabilities

### New Capabilities

- `back-connections`: a marked connection hands results back to an earlier node.

## Impact

- `remotemedia-sdk-base`: manifest, graph, session router, capability checks, telemetry descriptor, gRPC stream router, Node.js unary helper.
- An engine from before this change ignores the unknown field and refuses the circle, as it did.
- Hosts that split one pipeline over several processes have to carry the field, or refuse it.
