require "arrow-flight"
require "arrow-ipc"
require "querious-cluster"
require "querious-substrait"
require "./querious/live_flight/frame"
require "./querious/live_flight/bincode"
require "./querious/live_flight/stream"
require "./querious/live_flight/view"
require "./querious/live_flight/coordinator"
require "./querious/live_flight/incremental_agg"

module Querious
  # Reactive `LiveFrame` streaming protocol over Apache Arrow Flight (`arrow-flight`)
  # and Arrow IPC (`arrow-ipc`), providing typed live frames, schema-once streaming
  # codecs, bounded backpressured multiplexing, replay-from-sequence reconnects,
  # UI `ViewDelta` adapters, $O(\Delta)$ incremental live aggregation, and
  # SWIM-backed scatter-gather cluster coordination.
  #
  # ```
  # require "querious-live-flight"
  #
  # pool = Arrow::MemoryPool.new
  # schema = Arrow::Schema.new([
  #   Arrow::Field.new("metric", Arrow::DataType.utf8_view, nullable: false),
  #   Arrow::Field.new("value", Arrow::DataType.float64, nullable: false),
  # ])
  # batch = Arrow::RecordBatch.new(schema, [
  #   Arrow::Utf8ViewArray.from_values(["cpu"], pool: pool),
  #   Arrow::Float64Array.from_values([0.42], pool: pool),
  # ] of Arrow::ColumnArray)
  #
  # stream = Querious::LiveFlight::LiveStream.from_frames([
  #   Querious::LiveFlight::LiveFrame.schema(schema, shape: Querious::LiveFlight::ResponseShape::TimeSeries),
  #   Querious::LiveFlight::LiveFrame.data(batch),
  # ])
  # while frame = stream.next_frame
  #   puts frame.kind
  #   frame.release
  # end
  # ```
  module LiveFlight
  end
end
