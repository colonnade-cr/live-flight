require "json"
require "../src/querious-live-flight"

module LiveFlightBench
  struct BenchResult
    include JSON::Serializable

    getter name : String
    getter iterations : Int32
    getter min_ms : Float64
    getter median_ms : Float64
    getter p95_ms : Float64
    getter ops_per_sec : Float64
    getter items_per_sec : Float64
    getter unit : String

    def initialize(
      @name : String,
      @iterations : Int32,
      @min_ms : Float64,
      @median_ms : Float64,
      @p95_ms : Float64,
      @ops_per_sec : Float64,
      @items_per_sec : Float64,
      @unit : String,
    )
    end
  end

  struct BenchReport
    include JSON::Serializable

    getter shard : String
    getter benchmarks : Array(BenchResult)

    def initialize(@shard : String, @benchmarks : Array(BenchResult))
    end
  end

  def self.measure(
    name : String,
    items_per_iter : Int64,
    unit : String,
    warmup : Int32 = 2,
    iterations : Int32 = 10,
    &block : -> Nil
  ) : BenchResult
    warmup.times { block.call }

    times = Array(Float64).new(iterations)
    iterations.times do
      t0 = Time.instant
      block.call
      times << (Time.instant - t0).total_milliseconds
    end

    times.sort!
    min_ms = times.first
    mid = times.size // 2
    median_ms = times.size.odd? ? times[mid] : (times[mid - 1] + times[mid]) / 2.0
    p95_idx = ((times.size * 0.95).ceil.to_i - 1).clamp(0, times.size - 1)
    p95_ms = times[p95_idx]

    ops_per_sec = median_ms > 0.0 ? 1000.0 / median_ms : 0.0
    items_per_sec = items_per_iter.to_f64 * ops_per_sec

    BenchResult.new(
      name: name,
      iterations: iterations,
      min_ms: min_ms.round(3),
      median_ms: median_ms.round(3),
      p95_ms: p95_ms.round(3),
      ops_per_sec: ops_per_sec.round(1),
      items_per_sec: items_per_sec.round(1),
      unit: unit,
    )
  end

  def self.print_table(report : BenchReport) : Nil
    puts "Benchmark: #{report.shard}"
    puts "-" * 96
    printf("%-34s %5s %9s %9s %9s %14s %s\n", "Name", "Iters", "Min(ms)", "Med(ms)", "P95(ms)", "Throughput", "Unit")
    puts "-" * 96
    report.benchmarks.each do |b|
      printf(
        "%-34s %5d %9.3f %9.3f %9.3f %14.1f %s\n",
        b.name, b.iterations, b.min_ms, b.median_ms, b.p95_ms, b.items_per_sec, b.unit
      )
    end
    puts "-" * 96
  end

  def self.run : Nil
    json_mode = ARGV.includes?("--json")
    results = [] of BenchResult
    pool = Querious::Columnar::MemoryPool.new

    schema = Querious::Columnar::Schema.new([
      Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false),
      Querious::Columnar::Field.new("service", Querious::Columnar::DataType.utf8_view, nullable: false),
      Querious::Columnar::Field.new("latency_ms", Querious::Columnar::DataType.float64, nullable: false),
    ])

    services = ["gateway", "auth", "billing", "ingest", "query"]
    batches = Array(Querious::Columnar::RecordBatch).new(5) do |b_idx|
      n = 10_000
      base = b_idx.to_i64 * n
      Querious::Columnar::RecordBatch.new(schema, [
        Querious::Columnar::Int64Array.from_values(Array(Int64).new(n) { |i| base + i }, pool: pool),
        Querious::Columnar::Utf8ViewArray.from_values(Array(String).new(n) { |i| services[i % services.size] }, pool: pool),
        Querious::Columnar::Float64Array.from_values(Array(Float64).new(n) { |i| (i % 500) * 0.25 + 1.0 }, pool: pool),
      ] of Querious::Columnar::ColumnArray)
    end

    source_frames = batches.map_with_index do |b, idx|
      Querious::LiveFlight::LiveFrame.append(
        b,
        table: "spans",
        start_row_id: idx.to_i64 * 10_000,
        watermark_ns: (idx + 1).to_i64 * 1_000_000_000_i64,
      )
    end

    small_batch = Querious::Columnar::RecordBatch.new(schema, [
      Querious::Columnar::Int64Array.from_values([1_i64, 2_i64], pool: pool),
      Querious::Columnar::Utf8ViewArray.from_values(["gateway", "ingest"], pool: pool),
      Querious::Columnar::Float64Array.from_values([1.5, 4.25], pool: pool),
    ] of Querious::Columnar::ColumnArray)

    begin
      # 1. LiveFrame + BincodeCodec + Arrow IPC FlightData roundtrip over 50k rows
      results << measure("live_frame_bincode_50k", 50_000_i64, "rows/s", warmup: 2, iterations: 10) do
        total_rows = 0_i64
        source_frames.each do |frame|
          fd = frame.to_flight_data(pool, Querious::LiveFlight::WireFormat::Bincode, primary_table: "spans")
          decoded = Querious::LiveFlight::LiveFrame.from_flight_data(fd, pool)
          begin
            total_rows += decoded.batch.not_nil!.row_count
          ensure
            decoded.release
          end
        end
        raise "Unexpected row count: #{total_rows}" unless total_rows == 50_000_i64
      end

      # 2. LiveReplayBuffer append + cursor-resume over 10k frames (with ring wrap-around & eviction)
      results << measure("replay_buffer_append_10k", 10_000_i64, "frames/s", warmup: 2, iterations: 10) do
        replay = Querious::LiveFlight::LiveReplayBuffer.new(capacity: 2048)
        begin
          replayed_total = 0
          10_000.times do |i|
            frame = if (i & 3) == 0
                      Querious::LiveFlight::LiveFrame.append(
                        small_batch.retain,
                        start_row_id: i.to_i64,
                        watermark_ns: i.to_i64 * 1000_i64,
                      )
                    else
                      Querious::LiveFlight::LiveFrame.heartbeat(watermark_ns: i.to_i64 * 1000_i64)
                    end
            seq = replay.append(frame)
            frame.release

            if (i + 1) % 1000 == 0
              cursor = seq > 128_u64 ? seq - 128_u64 : 0_u64
              resumed, _gap = replay.replay_from(cursor)
              replayed_total += resumed.size
              resumed.each(&.release)
            end
          end
          raise "Unexpected replay count: #{replayed_total}" unless replayed_total == 1280
        ensure
          replay.close
        end
      end
    ensure
      small_batch.release
      source_frames.each(&.release)
    end

    report = BenchReport.new("querious-live-flight", results)
    if json_mode
      puts report.to_json
    else
      print_table(report)
    end
  end
end

LiveFlightBench.run
