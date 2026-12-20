require "json"
require "../src/querious-live-flight"

include Querious
include Querious::LiveFlight

# ---------------------------------------------------------------------------
# Helpers & Canonical Differential Comparison
# ---------------------------------------------------------------------------

def assert_true(cond : Bool, msg : String) : Nil
  raise "ASSERTION FAILED: #{msg}" unless cond
end

def approx_eq?(a : Float64?, b : Float64?, tol : Float64 = 1e-6) : Bool
  return true if a.nil? && b.nil?
  return false if a.nil? || b.nil?
  return true if a == b
  scale = Math.max(1.0, Math.max(a.abs, b.abs))
  (a - b).abs <= tol * scale
end

struct EventRecord
  getter id : Int64
  getter service : String
  getter region : String
  getter amount : Float64?
  getter event_ts_ns : Int64

  def initialize(@id, @service, @region, @amount, @event_ts_ns)
  end
end

struct AggRow
  getter service : String
  getter cnt : Int64
  getter cnt_amt : Int64
  getter total : Float64?
  getter min_amt : Float64?
  getter max_amt : Float64?
  getter avg_amt : Float64?

  def initialize(@service, @cnt, @cnt_amt, @total, @min_amt, @max_amt, @avg_amt)
  end

  def approx_eq?(other : AggRow) : Bool
    @service == other.service &&
      @cnt == other.cnt &&
      @cnt_amt == other.cnt_amt &&
      ::approx_eq?(@total, other.total) &&
      ::approx_eq?(@min_amt, other.min_amt) &&
      ::approx_eq?(@max_amt, other.max_amt) &&
      ::approx_eq?(@avg_amt, other.avg_amt)
  end
end

struct FilterRow
  getter id : Int64
  getter service : String
  getter region : String
  getter doubled : Float64

  def initialize(@id, @service, @region, @doubled)
  end

  def approx_eq?(other : FilterRow) : Bool
    @id == other.id &&
      @service == other.service &&
      @region == other.region &&
      ::approx_eq?(@doubled, other.doubled)
  end
end

def make_event_schema : Columnar::Schema
  Columnar::Schema.new([
    Columnar::Field.new("id", Columnar::DataType.int64, nullable: false),
    Columnar::Field.new("service", Columnar::DataType.utf8_view, nullable: false),
    Columnar::Field.new("region", Columnar::DataType.utf8_view, nullable: false),
    Columnar::Field.new("amount", Columnar::DataType.float64, nullable: true),
    Columnar::Field.new("event_ts_ns", Columnar::DataType.int64, nullable: false),
  ])
end

def build_event_batch(
  schema : Columnar::Schema,
  rows : Array(EventRecord),
  pool : Columnar::MemoryPool,
  ops : Array(Int8)? = nil,
) : Columnar::RecordBatch
  cols = [
    Columnar::Int64Array.from_values(rows.map(&.id), pool: pool).as(Columnar::ColumnArray),
    Columnar::Utf8ViewArray.from_values(rows.map(&.service), pool: pool).as(Columnar::ColumnArray),
    Columnar::Utf8ViewArray.from_values(rows.map(&.region), pool: pool).as(Columnar::ColumnArray),
    Columnar::Float64Array.from_nullable(rows.map(&.amount), pool: pool).as(Columnar::ColumnArray),
    Columnar::Int64Array.from_values(rows.map(&.event_ts_ns), pool: pool).as(Columnar::ColumnArray),
  ]
  ops_arr = ops ? Columnar::Int8Array.from_values(ops, pool: pool) : nil
  Columnar::RecordBatch.new(schema, cols, rows.size, nil, ops_arr)
end

# ---------------------------------------------------------------------------
# Unbounded Changelog TableProvider for Live EMIT CHANGES Subscriptions
# ---------------------------------------------------------------------------
class ChannelChangelogTable
  include TableProvider

  getter schema : Columnar::Schema
  @channel : Channel(StreamMessage)

  def initialize(@schema : Columnar::Schema, @channel : Channel(StreamMessage))
  end

  def boundedness : Boundedness
    Boundedness::Unbounded
  end

  def scan(
    projection : Array(Int32)?,
    filters : Array(LogicalExpr),
    fetch : Int64?,
  ) : ExecutionPlan
    ChannelChangelogScanExec.new(@schema, @channel, projection)
  end

  private class ChannelChangelogScanExec < ExecutionPlan
    getter full_schema : Columnar::Schema
    getter schema : Columnar::Schema
    @channel : Channel(StreamMessage)
    @projection : Array(Int32)?

    def initialize(@full_schema, @channel, @projection)
      @schema = if proj = @projection
                  @full_schema.project(proj)
                else
                  @full_schema
                end
    end

    def boundedness : Boundedness
      Boundedness::Unbounded
    end

    def children : Array(ExecutionPlan)
      [] of ExecutionPlan
    end

    def execute(partition : Int32, context : TaskContext) : RecordBatchStream
      ChannelChangelogStream.new(@schema, @channel, @projection, context.cancellation)
    end

    def describe(io : IO, indent : Int32 = 0) : Nil
      write_line(io, indent, "ChannelChangelogScanExec")
    end
  end

  private class ChannelChangelogStream < RecordBatchStream
    getter schema : Columnar::Schema
    @channel : Channel(StreamMessage)
    @projection : Array(Int32)?
    @cancellation : CancellationToken
    @closed = Atomic(Bool).new(false)

    def initialize(@schema, @channel, @projection, @cancellation)
    end

    def next_message : StreamMessage
      return EndOfStream.new if @closed.get || @cancellation.cancelled?
      msg = @channel.receive?
      return EndOfStream.new if msg.nil?
      if msg.is_a?(Columnar::RecordBatch) && (proj = @projection)
        projected = msg.project(proj)
        msg.release
        return projected
      end
      msg
    end

    def close : Nil
      return if @closed.swap(true)
      @cancellation.cancel
      while (queued = @channel.receive?)
        queued.release if queued.is_a?(Columnar::RecordBatch)
      end
    end
  end
end

# ---------------------------------------------------------------------------
# Live Reactive gRPC Arrow Flight Server
# ---------------------------------------------------------------------------
# Hosts BOTH:
# 1. Standard Arrow Flight `DoGet("sql:...")` over the current ground-truth table
#    (exercising real FlightServer + FlightClient batch SQL transport)
# 2. Live reactive `ResumableLiveHub` subscriptions over gRPC `DoAction` using
#    `LiveStreamEncoder` (supporting both JSON and Bincode wire formats +
#    `resume_from_seq` reconnect/replay!)
class LiveReactiveFlightService
  include Flight::FlightService

  private class ClientSubscription
    getter stream : LiveStream
    getter encoder : LiveStreamEncoder
    getter wire_format : WireFormat

    def initialize(@stream, @wire_format)
      @encoder = LiveStreamEncoder.new
    end

    def close : Nil
      @stream.close
    end
  end

  getter session : Session
  getter hub : ResumableLiveHub
  getter pool : Columnar::MemoryPool

  @mutex = Mutex.new
  @subs = {} of String => ClientSubscription
  @current_table : MemoryTable? = nil

  def initialize(@session : Session, @hub : ResumableLiveHub, @pool : Columnar::MemoryPool)
  end

  def update_snapshot_table(schema : Columnar::Schema, rows : Array(EventRecord)) : Nil
    batch = build_event_batch(schema, rows, @pool)
    tbl = @session.register_batches("events", schema, [batch])
    old = @mutex.synchronize do
      prev = @current_table
      @current_table = tbl
      prev
    end
    old.try(&.release)
  end

  def get_flight_info(descriptor : Flight::FlightDescriptor) : Flight::FlightInfo
    sql = String.new(descriptor.cmd)
    plan = @session.sql(sql).build
    Flight::FlightInfo.new(
      Flight::WireCodec.encode_schema(plan.schema),
      descriptor,
      [Flight::FlightEndpoint.new(Flight::Ticket.new("sql:#{sql}".to_slice), [] of Flight::Location)],
    )
  end

  def list_flights(criteria : Flight::Criteria) : Array(Flight::FlightInfo)
    [] of Flight::FlightInfo
  end

  def do_get(ticket : Flight::Ticket) : RecordBatchStream
    raw = String.new(ticket.ticket)
    sql = raw.starts_with?("sql:") ? raw[4..] : raw
    @session.execute_stream(@session.sql(sql).build)
  end

  def do_put(
    descriptor : Flight::FlightDescriptor,
    schema : Columnar::Schema,
    batches : Array(Columnar::RecordBatch),
  ) : Flight::PutResult
    batches.each(&.release)
    Flight::PutResult.new(Bytes.empty)
  end

  def do_action(action : Flight::Action) : Array(Flight::ActionResult)
    case action.type
    when "subscribe_live"
      req = JSON.parse(String.new(action.body))
      sub_id = req["sub_id"].as_s
      resume_seq = req["resume_from_seq"]?.try(&.as_i64?).try(&.to_u64)
      fmt = req["wire_format"]?.try(&.as_s?) == "bincode" ? WireFormat::Bincode : WireFormat::Json

      stream = @hub.subscribe(resume_from_seq: resume_seq, capacity: 256)
      old = @mutex.synchronize do
        prev = @subs[sub_id]?
        @subs[sub_id] = ClientSubscription.new(stream, fmt)
        prev
      end
      old.try(&.close)
      [Flight::ActionResult.new("ok".to_slice)]
    when "unsubscribe_live"
      sub_id = String.new(action.body)
      sub = @mutex.synchronize { @subs.delete(sub_id) }
      sub.try(&.close)
      [Flight::ActionResult.new("ok".to_slice)]
    when "poll_until_watermark"
      req = JSON.parse(String.new(action.body))
      sub_id = req["sub_id"].as_s
      target_wm = req["target_wm"].as_i64

      sub = @mutex.synchronize { @subs[sub_id]? }
      raise Error.new("Unknown live subscription #{sub_id.inspect}") unless sub

      results = [] of Flight::ActionResult
      loop do
        res = sub.stream.next_frame_with_timeout(2.seconds)
        case res
        when LiveFrame
          begin
            fd = sub.encoder.encode(res, @pool, wire_format: sub.wire_format)
            results << Flight::ActionResult.new(fd.to_proto)
            if res.kind.heartbeat? && (wm = res.metadata.watermark_ns) && wm >= target_wm
              break
            end
          ensure
            res.release
          end
        when :timeout
          raise Error.new("Timed out waiting for watermark #{target_wm} on live subscription #{sub_id}")
        when nil
          break
        end
      end
      results
    else
      raise UnsupportedError.new("Unknown action: #{action.type}")
    end
  end

  def close : Nil
    subs = @mutex.synchronize do
      list = @subs.values
      @subs.clear
      list
    end
    subs.each(&.close)
    old = @mutex.synchronize do
      prev = @current_table
      @current_table = nil
      prev
    end
    old.try(&.release)
  end
end

# ---------------------------------------------------------------------------
# View Extractors & Comparison Helpers
# ---------------------------------------------------------------------------

def extract_agg_from_mv(mv : MaterializedView) : Array(AggRow)
  mv.rows.map do |r|
    AggRow.new(
      service: r["service"].as(String),
      cnt: r["cnt"].as(Int64),
      cnt_amt: r["cnt_amt"].as(Int64),
      total: r["total"].as(Float64?),
      min_amt: r["min_amt"].as(Float64?),
      max_amt: r["max_amt"].as(Float64?),
      avg_amt: r["avg_amt"].as(Float64?),
    )
  end.sort_by!(&.service)
end

def extract_agg_from_batches(batches : Array(Columnar::RecordBatch)) : Array(AggRow)
  out = [] of AggRow
  batches.each do |b|
    svc = b["service"].as(Columnar::Utf8ViewArray)
    cnt = b["cnt"].as(Columnar::Int64Array)
    cnt_amt = b["cnt_amt"].as(Columnar::Int64Array)
    tot = b["total"].as(Columnar::Float64Array)
    mn = b["min_amt"].as(Columnar::Float64Array)
    mx = b["max_amt"].as(Columnar::Float64Array)
    av = b["avg_amt"].as(Columnar::Float64Array)
    sel = b.selection
    b.row_count.times do |lr|
      r = sel ? sel[lr].to_i32 : lr
      out << AggRow.new(
        service: svc[r].not_nil!,
        cnt: cnt[r].not_nil!,
        cnt_amt: cnt_amt[r].not_nil!,
        total: tot.null?(r) ? nil : tot[r],
        min_amt: mn.null?(r) ? nil : mn[r],
        max_amt: mx.null?(r) ? nil : mx[r],
        avg_amt: av.null?(r) ? nil : av[r],
      )
    end
  end
  out.sort_by!(&.service)
end

def extract_filter_from_mv(mv : MaterializedView) : Array(FilterRow)
  mv.rows.map do |r|
    FilterRow.new(
      id: r["id"].as(Int64),
      service: r["service"].as(String),
      region: r["region"].as(String),
      doubled: r["doubled"].as(Float64),
    )
  end.sort_by!(&.id)
end

def extract_filter_from_batches(batches : Array(Columnar::RecordBatch)) : Array(FilterRow)
  out = [] of FilterRow
  batches.each do |b|
    id = b["id"].as(Columnar::Int64Array)
    svc = b["service"].as(Columnar::Utf8ViewArray)
    reg = b["region"].as(Columnar::Utf8ViewArray)
    dbl = b["doubled"].as(Columnar::Float64Array)
    sel = b.selection
    b.row_count.times do |lr|
      r = sel ? sel[lr].to_i32 : lr
      out << FilterRow.new(
        id: id[r].not_nil!,
        service: svc[r].not_nil!,
        region: reg[r].not_nil!,
        doubled: dbl[r].not_nil!,
      )
    end
  end
  out.sort_by!(&.id)
end

def assert_agg_equal!(label : String, step : Int32, expected : Array(AggRow), actual : Array(AggRow)) : Nil
  if expected.size != actual.size
    raise "STEP #{step} [#{label}] group count mismatch: expected=#{expected.size} (#{expected.map(&.service)}), actual=#{actual.size} (#{actual.map(&.service)})"
  end
  expected.size.times do |i|
    unless expected[i].approx_eq?(actual[i])
      raise "STEP #{step} [#{label}] mismatch at group #{i}:\n  expected=#{expected[i].inspect}\n  actual=  #{actual[i].inspect}"
    end
  end
end

def assert_filter_equal!(label : String, step : Int32, expected : Array(FilterRow), actual : Array(FilterRow)) : Nil
  if expected.size != actual.size
    raise "STEP #{step} [#{label}] row count mismatch: expected=#{expected.size}, actual=#{actual.size}"
  end
  expected.size.times do |i|
    unless expected[i].approx_eq?(actual[i])
      raise "STEP #{step} [#{label}] mismatch at row #{i}:\n  expected=#{expected[i].inspect}\n  actual=  #{actual[i].inspect}"
    end
  end
end

def drain_mv_until_watermark!(stream : RecordBatchStream, mv : MaterializedView, target_wm : Int64) : Nil
  loop do
    msg = stream.next_message
    case msg
    when Columnar::RecordBatch
      begin
        mv.apply_batch(msg)
      ensure
        msg.release
      end
    when Watermark
      break if msg.timestamp >= target_wm
    when EndOfStream
      raise "Unexpected EndOfStream before watermark #{target_wm}"
    end
  end
end

# ---------------------------------------------------------------------------
# Main Live Reactive Differential Oracle Over gRPC Arrow Flight
# ---------------------------------------------------------------------------

puts "=== querious-live-flight Reactive Differential Oracle Over gRPC Flight ==="

server_pool = Columnar::MemoryPool.new
client_pool = Columnar::MemoryPool.new
oracle_pool = Columnar::MemoryPool.new
ctx = Fiber::ExecutionContext::Parallel.new("live-flight-interop", maximum: 4)

schema = make_event_schema
services = ["api", "auth", "billing", "db", "edge"]
regions = ["us-east", "us-west", "eu-west"]
rng = Random.new(20260402_u64)

filter_sql = "SELECT id, service, region, amount * 2.0 AS doubled FROM events WHERE amount >= 25.0"
agg_sql = "SELECT service, COUNT(*) AS cnt, COUNT(amount) AS cnt_amt, SUM(amount) AS total, MIN(amount) AS min_amt, MAX(amount) AS max_amt, AVG(amount) AS avg_amt FROM events GROUP BY service"

# Server-side live Flight service + ResumableLiveHub
flight_session = Session.new(RuntimeEnv.new(memory_pool: server_pool, execution_context: ctx))
hub = ResumableLiveHub.new(replay_capacity: 512)
flight_service = LiveReactiveFlightService.new(flight_session, hub, server_pool)
flight_server = Flight::FlightServer.new(
  flight_service,
  host: "127.0.0.1",
  port: 0,
  pool: server_pool,
  exec_ctx: ctx,
)
flight_server.start

# Engine-side live EMIT CHANGES sessions & MaterializedViews (filter+proj & grouped agg)
ch_filter = Channel(StreamMessage).new(64)
ch_agg = Channel(StreamMessage).new(64)

live_sess_filter = Session.new(RuntimeEnv.new(memory_pool: server_pool, execution_context: ctx))
live_sess_filter.register_table("events", ChannelChangelogTable.new(schema, ch_filter))
stream_filter = live_sess_filter.execute_stream(live_sess_filter.sql("#{filter_sql} EMIT CHANGES"))
mv_filter = MaterializedView.new(stream_filter.schema)

live_sess_agg = Session.new(RuntimeEnv.new(memory_pool: server_pool, execution_context: ctx))
live_sess_agg.register_table("events", ChannelChangelogTable.new(schema, ch_agg))
stream_agg = live_sess_agg.execute_stream(live_sess_agg.sql("#{agg_sql} EMIT CHANGES"))
mv_agg = MaterializedView.new(stream_agg.schema)

# Client-side reactive state (fed via gRPC Flight -> LiveStreamDecoder):
# 1. IncrementalLiveAggregator (COUNT(*), COUNT(col), SUM, MIN, MAX, AVG)
# 2. TableViewStrategy (maintaining live row table via ViewDeltas)
client_agg = IncrementalLiveAggregator.new(
  input_schema: schema,
  group_columns: ["service"],
  agg_specs: [
    LiveAggSpec.count_all("cnt"),
    LiveAggSpec.count("amount", "cnt_amt"),
    LiveAggSpec.sum("amount", "total"),
    LiveAggSpec.min("amount", "min_amt"),
    LiveAggSpec.max("amount", "max_amt"),
    LiveAggSpec.avg("amount", "avg_amt"),
  ],
  debounce_interval: 5.milliseconds,
  pool: client_pool,
)

view_sender, view_stream = LiveStream.pipe(256)
view_delta_ch = TableViewStrategy.new.transform(view_stream, capacity: 256)
client_table_rows = {} of Int64 => EventRecord

client = Flight::FlightClient.connect("127.0.0.1", flight_server.port)

begin
  puts "[1/4] Live Flight server running on 127.0.0.1:#{flight_server.port}; subscribing live client (JSON + Bincode)..."

  # Subscribe client on server via gRPC DoAction
  sub_id = "reactive-oracle-client"
  client.do_action(Flight::Action.new("subscribe_live", %({"sub_id":"#{sub_id}","wire_format":"json"}).to_slice))
  decoder = LiveStreamDecoder.new
  last_seen_seq = 0_u64

  # Publish initial Schema frame into ResumableLiveHub
  hub.publish(LiveFrame.schema(schema, shape: ResponseShape::Table, table: "events"))

  # Helper to apply decoded LiveFrames to client_agg + TableViewStrategy
  apply_flight_frames = ->(action_results : Array(Flight::ActionResult), dec : LiveStreamDecoder, expected_wm : Int64) : Nil do
    action_results.each do |ar|
      fd = Flight::FlightData.from_proto(ar.body)
      frame = dec.decode(fd, client_pool)
      if s = frame.seq_id
        assert_true(s > last_seen_seq, "Non-monotonic seq_id: got #{s}, last=#{last_seen_seq}")
        last_seen_seq = s
      end

      case frame.kind
      when FrameKind::Schema
        # Forward to TableViewStrategy
        view_sender.send(frame)
      when FrameKind::Append, FrameKind::Data
        if b = frame.batch
          client_agg.fold_batch(b, start_row_id: frame.metadata.start_row_id)
        end
        view_sender.send(frame)
      when FrameKind::Update
        if b = frame.batch
          client_agg.apply_update(frame.metadata.row_id, b)
        end
        view_sender.send(frame)
      when FrameKind::Expire
        if rid = frame.metadata.row_id
          client_agg.apply_expire(rid)
        end
        view_sender.send(frame)
      when FrameKind::Heartbeat
        view_sender.send(frame)
      else
        frame.release
      end
    end

    # Drain TableViewStrategy ViewDeltas up to expected_wm and update client_table_rows
    loop do
      delta = view_delta_ch.receive?
      raise "Unexpected ViewDelta channel close before watermark #{expected_wm}" unless delta
      begin
        case delta.kind
        when ViewDeltaKind::Ready
          # Schema acknowledged
        when ViewDeltaKind::RowsAppended
          if b = delta.batch
            base_rid = delta.row_id.not_nil!
            ids = b["id"].as(Columnar::Int64Array)
            svcs = b["service"].as(Columnar::Utf8ViewArray)
            regs = b["region"].as(Columnar::Utf8ViewArray)
            amts = b["amount"].as(Columnar::Float64Array)
            tss = b["event_ts_ns"].as(Columnar::Int64Array)
            b.row_count.times do |i|
              rid = base_rid + i.to_i64
              client_table_rows[rid] = EventRecord.new(
                id: ids[i].not_nil!,
                service: svcs[i].not_nil!,
                region: regs[i].not_nil!,
                amount: amts.null?(i) ? nil : amts[i],
                event_ts_ns: tss[i].not_nil!,
              )
            end
          end
        when ViewDeltaKind::RowsExpired
          if rid = delta.row_id
            client_table_rows.delete(rid)
          end
        when ViewDeltaKind::Heartbeat
          if (wm = delta.watermark_ns) && wm >= expected_wm
            break
          end
        end
      ensure
        delta.release
      end
    end
  end

  # Ground-truth table state keyed by row_id (== event id)
  ground_truth = {} of Int64 => EventRecord
  next_id = 1_i64
  current_watermark_ns = 1_000_000_i64

  total_inserts = 0
  total_updates = 0
  total_deletes = 0
  total_late_events = 0
  total_reconnects = 0

  # Helper to execute fresh batch SQL oracle over ground_truth AND compare all 4 reactive views!
  verify_all_views = ->(step : Int32, also_verify_via_flight_doget : Bool) : Nil do
    gt_rows = ground_truth.values.sort_by!(&.id)

    # Fresh batch SQL oracle session
    oracle_sess = Session.new(RuntimeEnv.new(memory_pool: oracle_pool, execution_context: ctx))
    gt_batch = build_event_batch(schema, gt_rows, oracle_pool)
    gt_tbl = oracle_sess.register_batches("events", schema, [gt_batch])

    expected_filter : Array(FilterRow)
    expected_agg : Array(AggRow)
    begin
      f_batches = oracle_sess.collect(oracle_sess.sql(filter_sql))
      expected_filter = begin
        extract_filter_from_batches(f_batches)
      ensure
        f_batches.each(&.release)
      end

      a_batches = oracle_sess.collect(oracle_sess.sql(agg_sql))
      expected_agg = begin
        extract_agg_from_batches(a_batches)
      ensure
        a_batches.each(&.release)
      end
    ensure
      gt_tbl.release
    end

    # 1. Compare EMIT CHANGES Filter+Projection MaterializedView
    assert_filter_equal!("EMIT CHANGES filter+proj MV", step, expected_filter, extract_filter_from_mv(mv_filter))

    # 2. Compare EMIT CHANGES Grouped Aggregate MaterializedView
    assert_agg_equal!("EMIT CHANGES grouped agg MV", step, expected_agg, extract_agg_from_mv(mv_agg))

    # 3. Compare gRPC Flight IncrementalLiveAggregator
    inc_batch = client_agg.snapshot_batch(client_pool)
    actual_inc_agg = begin
      extract_agg_from_batches([inc_batch])
    ensure
      inc_batch.release
    end
    assert_agg_equal!("LiveFlight IncrementalLiveAggregator", step, expected_agg, actual_inc_agg)

    # 4. Compare TableViewStrategy live row map against ground_truth
    assert_true(
      client_table_rows.size == ground_truth.size,
      "STEP #{step} TableViewStrategy row count mismatch: expected=#{ground_truth.size}, actual=#{client_table_rows.size}"
    )
    ground_truth.each do |rid, exp_row|
      act_row = client_table_rows[rid]?
      assert_true(!act_row.nil?, "STEP #{step} TableViewStrategy missing row_id=#{rid}")
      assert_true(act_row.not_nil! == exp_row, "STEP #{step} TableViewStrategy row mismatch for id=#{rid}: expected=#{exp_row.inspect}, actual=#{act_row.inspect}")
    end

    # 5. Periodically also cross-check batch SQL over real gRPC Flight DoGet!
    if also_verify_via_flight_doget
      flight_service.update_snapshot_table(schema, gt_rows)
      f_stream = client.do_get(Flight::Ticket.new("sql:#{agg_sql}".to_slice), client_pool)
      f_batches = begin
        f_stream.collect_batches
      ensure
        f_stream.close
      end
      flight_agg = begin
        extract_agg_from_batches(f_batches)
      ensure
        f_batches.each(&.release)
      end
      assert_agg_equal!("gRPC Flight DoGet SQL", step, expected_agg, flight_agg)
    end
  end

  # Helper to apply one randomized mutation step to ground_truth, EMIT CHANGES streams, and ResumableLiveHub
  apply_mutation_step = ->(step : Int32) : Int64 do
    # Advance step watermark monotonically (out-of-order late events will carry event_ts_ns < current_watermark_ns!)
    current_watermark_ns += 10_000_i64
    step_wm = current_watermark_ns

    # Choose operation: seed first 6 steps with inserts, then randomized mix of insert / update / delete / late event
    action = if step <= 6 || ground_truth.empty?
               :insert
             else
               roll = rng.rand(100)
               if roll < 32
                 :insert
               elsif roll < 58
                 :update
               elsif roll < 80
                 :delete
               else
                 :late_insert
               end
             end

    case action
    when :insert, :late_insert
      # Insert 1..3 rows (for :late_insert, timestamp is strictly behind current_watermark_ns!)
      count = action == :late_insert ? 1 : (1 + rng.rand(2))
      new_rows = Array(EventRecord).new(count) do
        rid = next_id
        next_id += 1
        svc = services[rng.rand(services.size)]
        reg = regions[rng.rand(regions.size)]
        amt = (rng.rand(6) == 0) ? nil : ((rng.rand(120) + 5).to_f64 + (rng.rand(4) * 0.25))
        ts = if action == :late_insert
               total_late_events += 1
               step_wm - (50_000_i64 + rng.rand(500_000).to_i64)
             else
               step_wm - rng.rand(5_000).to_i64
             end
        rec = EventRecord.new(rid, svc, reg, amt, ts)
        ground_truth[rid] = rec
        total_inserts += 1
        rec
      end

      ops = Array(Int8).new(new_rows.size, ChangelogOp::Insert.value)
      b_filter = build_event_batch(schema, new_rows, server_pool, ops)
      b_agg = b_filter.retain
      b_hub = build_event_batch(schema, new_rows, server_pool)

      ch_filter.send(b_filter)
      ch_agg.send(b_agg)
      hub.publish(LiveFrame.append(b_hub, table: "events", start_row_id: new_rows[0].id, watermark_ns: step_wm))
    when :update
      keys = ground_truth.keys.sort!
      rid = keys[rng.rand(keys.size)]
      old_rec = ground_truth[rid]

      # Half of updates move the row across groups (`service`), half stay in-group;
      # also exercise NULL <-> non-NULL transitions!
      new_svc = rng.rand(2) == 0 ? services[rng.rand(services.size)] : old_rec.service
      new_reg = regions[rng.rand(regions.size)]
      new_amt = (rng.rand(5) == 0) ? nil : ((rng.rand(120) + 5).to_f64 + (rng.rand(4) * 0.25))
      # Occasionally attach a late event_ts_ns on update too
      new_ts = rng.rand(3) == 0 ? (step_wm - 250_000_i64) : step_wm
      total_late_events += 1 if new_ts < step_wm - 10_000_i64

      new_rec = EventRecord.new(rid, new_svc, new_reg, new_amt, new_ts)
      ground_truth[rid] = new_rec
      total_updates += 1

      b_filter = build_event_batch(
        schema,
        [old_rec, new_rec],
        server_pool,
        [ChangelogOp::UpdateBefore.value, ChangelogOp::UpdateAfter.value],
      )
      b_agg = b_filter.retain
      b_hub = build_event_batch(schema, [new_rec], server_pool)

      ch_filter.send(b_filter)
      ch_agg.send(b_agg)
      hub.publish(LiveFrame.update(b_hub, row_id: rid, table: "events", watermark_ns: step_wm))
    when :delete
      keys = ground_truth.keys.sort!
      rid = keys[rng.rand(keys.size)]
      old_rec = ground_truth.delete(rid).not_nil!
      total_deletes += 1

      b_filter = build_event_batch(schema, [old_rec], server_pool, [ChangelogOp::Delete.value])
      b_agg = b_filter.retain

      ch_filter.send(b_filter)
      ch_agg.send(b_agg)
      hub.publish(LiveFrame.expire(row_id: rid, table: "events", watermark_ns: step_wm))
    end

    # Emit step watermark marker on all streams so verification is 100% barrier-synchronized!
    ch_filter.send(Watermark.new(step_wm))
    ch_agg.send(Watermark.new(step_wm))
    hub.publish(LiveFrame.heartbeat(watermark_ns: step_wm, table: "events"))
    step_wm
  end

  puts "[2/4] Driving 40 randomized mutation rounds (inserts, updates, deletes, out-of-order late events)..."

  # Rounds 1..15: connected with JSON wire format, verifying after EVERY step
  (1..15).each do |step|
    step_wm = apply_mutation_step.call(step)
    drain_mv_until_watermark!(stream_filter, mv_filter, step_wm)
    drain_mv_until_watermark!(stream_agg, mv_agg, step_wm)
    polled = client.do_action(
      Flight::Action.new("poll_until_watermark", %({"sub_id":"#{sub_id}","target_wm":#{step_wm}}).to_slice)
    )
    apply_flight_frames.call(polled, decoder, step_wm)
    verify_all_views.call(step, step % 5 == 0)
  end
  puts "      Steps 1..15 verified 100% exact (JSON wire, live_rows=#{ground_truth.size}, seq=#{last_seen_seq})."

  # -------------------------------------------------------------------------
  # Reconnect & Replay #1 (Steps 16..20 while disconnected, reconnect with Bincode wire!)
  # -------------------------------------------------------------------------
  puts "[3/4] Testing client disconnect + reconnect/replay over gRPC Flight (JSON -> Bincode)..."
  client.do_action(Flight::Action.new("unsubscribe_live", sub_id.to_slice))
  disconnected_seq = last_seen_seq
  client.close

  # Apply 5 randomized mutations while client is completely disconnected!
  last_wm = current_watermark_ns
  (16..20).each do |step|
    last_wm = apply_mutation_step.call(step)
    drain_mv_until_watermark!(stream_filter, mv_filter, last_wm)
    drain_mv_until_watermark!(stream_agg, mv_agg, last_wm)
  end

  # Reconnect with a fresh FlightClient using Bincode wire format & resume_from_seq!
  client = Flight::FlightClient.connect("127.0.0.1", flight_server.port)
  decoder = LiveStreamDecoder.new
  client.do_action(
    Flight::Action.new(
      "subscribe_live",
      %({"sub_id":"#{sub_id}","resume_from_seq":#{disconnected_seq},"wire_format":"bincode"}).to_slice,
    )
  )
  replayed = client.do_action(
    Flight::Action.new("poll_until_watermark", %({"sub_id":"#{sub_id}","target_wm":#{last_wm}}).to_slice)
  )
  assert_true(replayed.size >= 10, "Expected at least 10 replayed frames for 5 missed steps, got #{replayed.size}")
  apply_flight_frames.call(replayed, decoder, last_wm)
  verify_all_views.call(20, true)
  total_reconnects += 1
  puts "      Reconnect #1 (Bincode) replayed #{replayed.size} frames from seq #{disconnected_seq} -> #{last_seen_seq}; 100% exact match!"

  # Rounds 21..30: live connected over Bincode wire format, verifying after EVERY step
  (21..30).each do |step|
    step_wm = apply_mutation_step.call(step)
    drain_mv_until_watermark!(stream_filter, mv_filter, step_wm)
    drain_mv_until_watermark!(stream_agg, mv_agg, step_wm)
    polled = client.do_action(
      Flight::Action.new("poll_until_watermark", %({"sub_id":"#{sub_id}","target_wm":#{step_wm}}).to_slice)
    )
    apply_flight_frames.call(polled, decoder, step_wm)
    verify_all_views.call(step, step % 5 == 0)
  end

  # Reconnect & Replay #2 (Steps 31..35 while disconnected, reconnect with JSON wire!)
  client.do_action(Flight::Action.new("unsubscribe_live", sub_id.to_slice))
  disconnected_seq2 = last_seen_seq
  client.close

  (31..35).each do |step|
    last_wm = apply_mutation_step.call(step)
    drain_mv_until_watermark!(stream_filter, mv_filter, last_wm)
    drain_mv_until_watermark!(stream_agg, mv_agg, last_wm)
  end

  client = Flight::FlightClient.connect("127.0.0.1", flight_server.port)
  decoder = LiveStreamDecoder.new
  client.do_action(
    Flight::Action.new(
      "subscribe_live",
      %({"sub_id":"#{sub_id}","resume_from_seq":#{disconnected_seq2},"wire_format":"json"}).to_slice,
    )
  )
  replayed2 = client.do_action(
    Flight::Action.new("poll_until_watermark", %({"sub_id":"#{sub_id}","target_wm":#{last_wm}}).to_slice)
  )
  apply_flight_frames.call(replayed2, decoder, last_wm)
  verify_all_views.call(35, true)
  total_reconnects += 1
  puts "      Reconnect #2 (JSON) replayed #{replayed2.size} frames from seq #{disconnected_seq2} -> #{last_seen_seq}; 100% exact match!"

  # Rounds 36..40: final live verification rounds
  (36..40).each do |step|
    step_wm = apply_mutation_step.call(step)
    drain_mv_until_watermark!(stream_filter, mv_filter, step_wm)
    drain_mv_until_watermark!(stream_agg, mv_agg, step_wm)
    polled = client.do_action(
      Flight::Action.new("poll_until_watermark", %({"sub_id":"#{sub_id}","target_wm":#{step_wm}}).to_slice)
    )
    apply_flight_frames.call(polled, decoder, step_wm)
    verify_all_views.call(step, step == 40)
  end

  puts "[4/4] All 40 steps verified! Stats: inserts=#{total_inserts}, updates=#{total_updates}, deletes=#{total_deletes}, late_events=#{total_late_events}, reconnects=#{total_reconnects}, final_rows=#{ground_truth.size}."
ensure
  client.close rescue nil
  view_sender.finish
  view_stream.close
  while (d = view_delta_ch.receive?)
    d.release
  end
  ch_filter.close
  ch_agg.close
  stream_filter.close
  stream_agg.close
  flight_server.stop
  flight_service.close
  hub.close
end

Fiber.yield

assert_true(server_pool.used_bytes == 0_i64, "Memory leak in server_pool: #{server_pool.used_bytes} bytes!")
assert_true(client_pool.used_bytes == 0_i64, "Memory leak in client_pool: #{client_pool.used_bytes} bytes!")
assert_true(oracle_pool.used_bytes == 0_i64, "Memory leak in oracle_pool: #{oracle_pool.used_bytes} bytes!")

puts "=== PASS: querious-live-flight (40 reactive steps + 2 disconnect/replays over gRPC Flight JSON+Bincode, 0 MemoryPool leaks) ==="
