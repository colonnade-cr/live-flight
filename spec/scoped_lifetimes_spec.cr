require "./spec_helper"

describe "QueryFlow::LiveFlight::LiveStream#each_frame" do
  it "auto-releases every frame and closes the stream on exit" do
    pool = Arrow::MemoryPool.new
    schema = Arrow::Schema.new([
      Arrow::Field.new("metric", Arrow::DataType.utf8_view, nullable: false),
      Arrow::Field.new("value", Arrow::DataType.float64, nullable: false),
    ])
    batch = Arrow::RecordBatch.new(schema, [
      Arrow::Utf8ViewArray.from_values(["cpu"], pool: pool),
      Arrow::Float64Array.from_values([0.42], pool: pool),
    ] of Arrow::ColumnArray)

    stream = QueryFlow::LiveFlight::LiveStream.from_frames([
      QueryFlow::LiveFlight::LiveFrame.schema(schema, shape: QueryFlow::LiveFlight::ResponseShape::TimeSeries),
      QueryFlow::LiveFlight::LiveFrame.data(batch),
    ])

    seen = 0
    stream.each_frame do |_frame|
      seen += 1
    end

    seen.should eq(2)
    stream.closed?.should be_true
    pool.used_bytes.should eq(0)
  end
end
