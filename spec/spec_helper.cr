require "spec"
require "../src/queryflow-live-flight"

def with_checked_pool(limit_bytes : Int64? = nil, &block : Arrow::MemoryPool ->)
  pool = Arrow::MemoryPool.new(limit_bytes: limit_bytes)
  begin
    yield pool
    pool.used_bytes.should eq(0_i64)
    pool.live_allocations.should eq(0_i64)
  ensure
    pool.trim_cache
  end
end

def make_sample_schema : Arrow::Schema
  Arrow::Schema.new([
    Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
    Arrow::Field.new("service", Arrow::DataType.utf8_view, nullable: true),
    Arrow::Field.new("latency_ms", Arrow::DataType.float64, nullable: false),
  ])
end

def make_sample_batch(
  schema : Arrow::Schema,
  pool : Arrow::MemoryPool,
  ids : Array(Int64),
  services : Array(String?),
  latencies : Array(Float64),
) : Arrow::RecordBatch
  Arrow::RecordBatch.new(schema, [
    Arrow::Int64Array.from_values(ids, pool: pool).as(Arrow::ColumnArray),
    Arrow::Utf8ViewArray.from_nullable(services, pool: pool).as(Arrow::ColumnArray),
    Arrow::Float64Array.from_values(latencies, pool: pool).as(Arrow::ColumnArray),
  ])
end

def wait_until(timeout : Time::Span = 3.seconds, poll : Time::Span = 10.milliseconds, & : -> Bool) : Bool
  deadline = Time.instant + timeout
  while Time.instant < deadline
    return true if yield
    sleep poll
  end
  yield
end
