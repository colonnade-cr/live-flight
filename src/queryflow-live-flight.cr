require "arrow-flight"
require "arrow-ipc"
require "queryflow-cluster"
require "queryflow-substrait"
require "./queryflow/live_flight/frame"
require "./queryflow/live_flight/bincode"
require "./queryflow/live_flight/stream"
require "./queryflow/live_flight/view"
require "./queryflow/live_flight/coordinator"
require "./queryflow/live_flight/incremental_agg"

module QueryFlow
  # Reactive `LiveFrame` streaming protocol over Apache Arrow Flight (`arrow-flight`)
  # and Arrow IPC (`arrow-ipc`), providing typed live frames, schema-once streaming
  # codecs, bounded backpressured multiplexing, replay-from-sequence reconnects,
  # UI `ViewDelta` adapters, $O(\Delta)$ incremental live aggregation, and
  # SWIM-backed scatter-gather cluster coordination.
  #
  # ```
  # require "queryflow-live-flight"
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
  # stream = QueryFlow::LiveFlight::LiveStream.from_frames([
  #   QueryFlow::LiveFlight::LiveFrame.schema(schema, shape: QueryFlow::LiveFlight::ResponseShape::TimeSeries),
  #   QueryFlow::LiveFlight::LiveFrame.data(batch),
  # ])
  # while frame = stream.next_frame
  #   puts frame.kind
  #   frame.release
  # end
  # ```
  module LiveFlight
  end
end
