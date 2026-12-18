# querious-live-flight

Reactive `LiveFrame` streaming protocol over Apache Arrow Flight for Querious—combining Arrow Flight SQL, Arrow IPC, SWIM cluster membership, and Substrait plans to deliver live incremental table/time-series/heatmap updates, stream multiplexing, and scatter-gather cluster queries.

## Features

- **Typed `LiveFrame` wire protocol:** Carries `FrameKind` messages (`Schema`, `Data`, `Append`, `Update`, `Expire`, `Replace`, `Heartbeat`, `Warning`, `Complete`) with JSON metadata, Bincode helpers (`bincode.cr`), and Arrow IPC `RecordBatch` payloads.
- **Multiplexed & resumable live streams:** `LiveStream`, `LiveStreamSender`, `HeartbeatEmitter`, `StreamMultiplexer`, `LiveReplayBuffer`, and `ResumableLiveHub` enable backpressured fan-out and replay-from-sequence reconnects.
- **UI-ready reactive views:** `ViewDelta` and `ViewStrategy` adapt streaming `LiveFrame`s into `ResponseShape::Table`, `TimeSeries`, and `Heatmap` view state updates.
- **Incremental live aggregation & cluster coordination:** `IncrementalLiveAggregator` (`LiveAggSpec`) maintains streaming aggregates, while `ClusterQueryCoordinator` fans out Substrait/Flight SQL legs across SWIM cluster peers and merges results.

## Installation

Add this to your application's `shard.yml`:

```yaml
dependencies:
  querious-live-flight:
    github: querious-cr/live-flight
    branch: main
```

**Native prerequisites:** `libzstd-dev`, `pkg-config`, and `libssl-dev` (via `querious-flight-sql` and `querious-cluster`).

## Quick Example

```crystal
require "querious-live-flight"

pool = Querious::Columnar::MemoryPool.new
schema = Querious::Columnar::Schema.new([
  Querious::Columnar::Field.new("metric", Querious::Columnar::DataType.utf8_view, nullable: false),
  Querious::Columnar::Field.new("value", Querious::Columnar::DataType.float64, nullable: false),
])
batch = Querious::Columnar::RecordBatch.new(schema, [
  Querious::Columnar::Utf8ViewArray.from_values(["cpu"], pool: pool),
  Querious::Columnar::Float64Array.from_values([0.42], pool: pool),
] of Querious::Columnar::ColumnArray)

stream = Querious::LiveFlight::LiveStream.from_frames([
  Querious::LiveFlight::LiveFrame.schema(schema, shape: Querious::LiveFlight::ResponseShape::TimeSeries),
  Querious::LiveFlight::LiveFrame.data(batch),
])
while frame = stream.next_frame
  puts "Frame kind: #{frame.metadata.kind}"
end
batch.release
```

## Testing & Benchmarking

```bash
crystal spec
crystal spec -Dexecution_context
crystal run --release -Dexecution_context bench/benchmark.cr
```
