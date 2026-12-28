# colonnade-live-flight

Reactive `LiveFrame` streaming protocol over Apache Arrow Flight for Colonnade—combining [`arrow-cr/arrow-flight`](https://github.com/arrow-cr/arrow-flight), [`arrow-cr/arrow-ipc`](https://github.com/arrow-cr/arrow-ipc), SWIM cluster membership ([`colonnade-cr/cluster`](https://github.com/colonnade-cr/cluster)), and Substrait plans ([`colonnade-cr/substrait`](https://github.com/colonnade-cr/substrait)) to deliver live incremental table, time-series, and heatmap updates, stream multiplexing, and scatter-gather cluster queries.

## Features

- **Typed `LiveFrame` wire protocol (`frame.cr`, `bincode.cr`):** Carries `FrameKind` messages (`Schema`, `Data`, `Append`, `Update`, `Expire`, `Replace`, `Heartbeat`, `Warning`, `Complete`) with JSON or Bincode `FrameMetadata` in `Arrow::Flight::FlightData#app_metadata` and Arrow IPC `Arrow::RecordBatch` payloads, plus stateful schema-once `LiveStreamEncoder` / `LiveStreamDecoder`.
- **Multiplexed & resumable live streams (`stream.cr`):** `LiveStream`, `LiveStreamSender`, `HeartbeatEmitter`, `StreamMultiplexer`, `LiveReplayBuffer`, and `ResumableLiveHub` enable backpressured fan-out, watermark alignment, and `resume_from_seq` replay reconnects.
- **UI-ready reactive views (`view.cr`):** `ViewDelta` and `ViewStrategy` (`TableViewStrategy`) adapt streaming `LiveFrame`s into `ResponseShape::Table`, `TimeSeries`, `Heatmap`, `TraceTimeline`, `TraceTree`, `PatternGroups`, and `Scalar` view state updates.
- **Incremental live aggregation & cluster coordination (`incremental_agg.cr`, `coordinator.cr`):** `IncrementalLiveAggregator` (`LiveAggSpec`) maintains $O(\Delta)$ streaming aggregates (`COUNT`, `SUM`, `MIN`, `MAX`, `AVG`) with debounced `Replace` frames, while `ClusterQueryCoordinator` fans out pooled Arrow Flight legs across SWIM cluster peers and merges results.

## Installation

Add this to your application's `shard.yml`:

```yaml
dependencies:
  colonnade-live-flight:
    github: colonnade-cr/live-flight
    branch: main
```

**Native prerequisites:** `libzstd-dev`, `pkg-config`, and `libssl-dev` (via `arrow-flight`, `arrow-ipc`, and `colonnade-cluster`).

## Quick Example

```crystal
require "colonnade-live-flight"

pool = Arrow::MemoryPool.new
schema = Arrow::Schema.new([
  Arrow::Field.new("metric", Arrow::DataType.utf8_view, nullable: false),
  Arrow::Field.new("value", Arrow::DataType.float64, nullable: false),
])
batch = Arrow::RecordBatch.new(schema, [
  Arrow::Utf8ViewArray.from_values(["cpu"], pool: pool),
  Arrow::Float64Array.from_values([0.42], pool: pool),
] of Arrow::ColumnArray)

stream = Colonnade::LiveFlight::LiveStream.from_frames([
  Colonnade::LiveFlight::LiveFrame.schema(schema, shape: Colonnade::LiveFlight::ResponseShape::TimeSeries),
  Colonnade::LiveFlight::LiveFrame.data(batch),
])
while frame = stream.next_frame
  puts "Frame kind: #{frame.metadata.kind}"
  frame.release
end
```

## Testing & Benchmarking

```bash
crystal spec
crystal spec -Dexecution_context
crystal run --release -Dexecution_context bench/benchmark.cr
```

## License

MIT
