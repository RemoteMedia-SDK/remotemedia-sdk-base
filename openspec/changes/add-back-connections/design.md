## Decisions

1. **The author marks the connection.** Guessing which connection of a circle leads back would make the order of the nodes depend on a guess, and would let a mistaken circle through.

2. **A back connection refuses instead of waiting.** Two full queues in a circle would otherwise wait for each other for ever. Forward connections keep their backpressure. The queue that a back connection feeds holds 1024 frames instead of 16, so a burst of results is not refused.

3. **A back connection does not keep its target open; the router does.** A pipeline ends from its sources on, as each queue loses its last sender. In a circle that never happens. Every frame therefore carries a token while it is queued, being worked on, or passed on as an output. When input has ended and the last token is gone, nothing can come back any more, and the router closes the queues it held open. Sessions without back connections create no tokens.

4. **A node whose only outputs lead back is not a sink.** Its results are meant for the node it hands them to. `is_output_node` sends them to the client too.

## Limits

- Work that a node does outside its calls and emits later is not waited for when the session ends by itself, as for any other node.
- A circle that never stops passing frames around keeps a session open after its input has ended, until the session is closed.
- The gRPC `StreamPipeline` router sends every packet through one loop that waits for full queues, so it refuses back connections.
