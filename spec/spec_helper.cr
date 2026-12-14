require "spec"
require "../src/querious-live-flight"

def with_checked_pool(limit_bytes : Int64? = nil, &block : Querious::Columnar::MemoryPool ->)
  pool = Querious::Columnar::MemoryPool.new(limit_bytes: limit_bytes)
  begin
    yield pool
    pool.used_bytes.should eq(0_i64)
    pool.live_allocations.should eq(0_i64)
  ensure
    pool.trim_cache
  end
end

def make_sample_schema : Querious::Columnar::Schema
  Querious::Columnar::Schema.new([
    Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false),
    Querious::Columnar::Field.new("service", Querious::Columnar::DataType.utf8_view, nullable: true),
    Querious::Columnar::Field.new("latency_ms", Querious::Columnar::DataType.float64, nullable: false),
  ])
end

def make_sample_batch(
  schema : Querious::Columnar::Schema,
  pool : Querious::Columnar::MemoryPool,
  ids : Array(Int64),
  services : Array(String?),
  latencies : Array(Float64),
) : Querious::Columnar::RecordBatch
  Querious::Columnar::RecordBatch.new(schema, [
    Querious::Columnar::Int64Array.from_values(ids, pool: pool).as(Querious::Columnar::ColumnArray),
    Querious::Columnar::Utf8ViewArray.from_nullable(services, pool: pool).as(Querious::Columnar::ColumnArray),
    Querious::Columnar::Float64Array.from_values(latencies, pool: pool).as(Querious::Columnar::ColumnArray),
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
