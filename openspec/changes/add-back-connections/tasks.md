## Tasks (remotemedia-sdk-base)

### 1. Manifest and graph
- [x] 1.1 `Connection.back`, left out of the serialized manifest when false.
- [x] 1.2 `PipelineGraph` leaves back connections out of order, cycle check, sources and sinks; the cycle error names the circle and the mark.
- [x] 1.3 One-pass executors and the gRPC `StreamPipeline` router refuse a marked manifest.

### 2. Delivery
- [x] 2.1 A back connection never waits; a refused frame is a drop of the edge and an error of the target.
- [x] 2.2 A session whose input has ended finishes the frames under way before it closes the circle.

### 3. Checks and telemetry
- [x] 3.1 Capability resolution and handshake settle formats without back connections and still check each one; inserted converters keep the mark on the last hop.
- [x] 3.2 The session descriptor and the manifest report show the mark and the queue size.
- [x] 3.3 The Node.js unary helper and the gRPC client treat a node fed only by back connections as a source.

### 4. Tests and docs
- [x] 4.1 Order, self-ending sessions, fan-out, ports, errors, stops, full queue, growing and endless circles, participants, refusals, unchanged manifests (`src/transport/executor/tests/back.rs`).
- [x] 4.2 Connections that lead back in the Node.js README.

### 5. Other repositories
- [ ] 5.1 Hosts that split a pipeline over several processes: carry the mark, or refuse a back connection between two parts.
