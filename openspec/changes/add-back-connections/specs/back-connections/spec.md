## ADDED Requirements

### Requirement: Marked back connections
A manifest connection SHALL accept `back: true`. The runtime SHALL leave such a connection out of the execution order, the cycle check and the search for source and sink nodes, and SHALL deliver what the source node emits to the target node in order, by port, as for any other connection.

#### Scenario: A worker answers the node that asked
- **WHEN** node A is connected to node B, and B to A with `back: true`
- **THEN** the session starts, A is the source, and A receives every result of B in order

#### Scenario: No circle
- **WHEN** a marked connection is not part of a circle
- **THEN** the session starts and the connection delivers

### Requirement: Unmarked circles are refused
The runtime SHALL refuse a manifest with a circle that has no marked connection. The error SHALL name the nodes of the circle and the mark.

#### Scenario: Forgotten mark
- **WHEN** A is connected to B and B to A, both unmarked
- **THEN** creating the session fails with an error that contains `"back": true`

### Requirement: A circle cannot deadlock
A back connection SHALL NOT wait for a full queue. The runtime SHALL refuse the frame, count it as a drop of that edge and report an error of the target node.

#### Scenario: The target does not keep up
- **WHEN** a worker hands back more results than the target's queue holds
- **THEN** the worker goes on, and delivered plus dropped frames equal the results sent

### Requirement: Results on their way survive the end of input
When a session's input has ended, the runtime SHALL process the frames under way, including those that reach a node over a back connection, before it ends the session.

#### Scenario: Input ends while the worker works
- **WHEN** input ends after a node has asked its worker
- **THEN** the answer comes back, its output reaches the client, and then the session ends

### Requirement: The mark is visible
The session descriptor and the manifest report SHALL mark back connections. Both, and the serialized manifest, SHALL stay unchanged for connections without the mark.

#### Scenario: Telemetry
- **WHEN** a client reads the descriptor of a session with a back connection
- **THEN** that edge has `back: true`, with frame and drop counters like the other edges

### Requirement: Executors without back connections refuse them
An executor that runs every node once, and the gRPC `StreamPipeline` session, SHALL refuse a manifest with a back connection and name the connection.

#### Scenario: Batch execution
- **WHEN** a marked manifest is run by the one-pass executor
- **THEN** it fails before any node runs
