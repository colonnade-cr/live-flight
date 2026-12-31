require "./spec_helper"

include QueryFlow
include QueryFlow::LiveFlight

private class TestLivePeerFlightService
  include Arrow::Flight::FlightService

  def initialize(@session : QueryFlow::Session)
  end

  def get_flight_info(descriptor : Arrow::Flight::FlightDescriptor) : Arrow::Flight::FlightInfo
    sql = String.new(descriptor.cmd)
    plan = @session.sql(sql)
    Arrow::Flight::FlightInfo.new(
      Arrow::Flight::WireCodec.encode_schema(plan.schema),
      descriptor,
      [Arrow::Flight::FlightEndpoint.new(Arrow::Flight::Ticket.new("sql:#{sql}".to_slice))],
    )
  end

  def list_flights(criteria : Arrow::Flight::Criteria) : Array(Arrow::Flight::FlightInfo)
    [] of Arrow::Flight::FlightInfo
  end

  def do_get(ticket : Arrow::Flight::Ticket) : Arrow::BatchStream
    raw = String.new(ticket.ticket)
    sql = raw.starts_with?("sql:") ? raw[4..] : raw
    @session.execute_stream(@session.sql(sql))
  end

  def do_put(descriptor : Arrow::Flight::FlightDescriptor, schema : Arrow::Schema, batches : Array(Arrow::RecordBatch)) : Arrow::Flight::PutResult
    batches.each(&.release)
    Arrow::Flight::PutResult.new
  end

  def do_action(action : Arrow::Flight::Action) : Array(Arrow::Flight::ActionResult)
    [] of Arrow::Flight::ActionResult
  end
end

describe QueryFlow::LiveFlight do
  describe "LiveFrame <-> Arrow::Flight::FlightData Arrow IPC wire round-trip" do
    it "round-trips Schema, Data, Append, Update, Expire, Replace, Heartbeat, Warning, and Complete frames for primary and auxiliary tables" do
      with_checked_pool do |pool|
        schema = make_sample_schema
        aux_schema = Arrow::Schema.new([
          Arrow::Field.new("span_id", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("op", Arrow::DataType.utf8_view, nullable: false),
        ])

        cols = [
          ColumnDef.new("id", "Int64", "key"),
          ColumnDef.new("service", "Utf8View", "tag"),
          ColumnDef.new("latency_ms", "Float64", "metric"),
        ]

        # 1. Schema frame (primary table: nil)
        schema_frame = LiveFrame.schema(schema, shape: ResponseShape::TimeSeries, table: nil, columns: cols)
        schema_fd = schema_frame.to_flight_data(pool)
        # Also verify Protobuf wire encoding of FlightData itself
        schema_fd_wire = Arrow::Flight::FlightData.from_proto(schema_fd.to_proto)
        decoded_schema_frame = LiveFrame.from_flight_data(schema_fd_wire, pool)
        begin
          decoded_schema_frame.kind.should eq(FrameKind::Schema)
          decoded_schema_frame.table.should be_nil
          decoded_schema_frame.metadata.shape.should eq(ResponseShape::TimeSeries)
          decoded_schema_frame.metadata.columns.should eq(cols)
          decoded_schema_frame.schema.not_nil!.fields.map(&.name).should eq(["id", "service", "latency_ms"])
          decoded_schema_frame.batch.should be_nil
          # Verify official Arrow IPC V5 continuation marker in data_body
          IO::ByteFormat::LittleEndian.decode(UInt32, schema_fd_wire.data_body[0, 4]).should eq(0xFFFFFFFF_u32)
        ensure
          decoded_schema_frame.release
          schema_frame.release
        end

        # 2. Schema frame (auxiliary table: "spans")
        aux_schema_frame = LiveFrame.schema(aux_schema, shape: ResponseShape::TraceTimeline, table: "spans")
        aux_decoded = LiveFrame.from_flight_data(Arrow::Flight::FlightData.from_proto(aux_schema_frame.to_flight_data(pool).to_proto), pool)
        begin
          aux_decoded.kind.should eq(FrameKind::Schema)
          aux_decoded.table.should eq("spans")
          aux_decoded.metadata.shape.should eq(ResponseShape::TraceTimeline)
          aux_decoded.schema.not_nil!.fields.map(&.name).should eq(["span_id", "op"])
        ensure
          aux_decoded.release
          aux_schema_frame.release
        end

        # 3. Data frame (primary table)
        data_batch = make_sample_batch(schema, pool, [10_i64, 20_i64], ["api", nil], [1.5, 42.25])
        data_frame = LiveFrame.data(data_batch, table: nil, start_row_id: 100_i64, watermark_ns: 1_000_i64)
        decoded_data = LiveFrame.from_flight_data(Arrow::Flight::FlightData.from_proto(data_frame.to_flight_data(pool).to_proto), pool)
        begin
          decoded_data.kind.should eq(FrameKind::Data)
          decoded_data.table.should be_nil
          decoded_data.metadata.start_row_id.should eq(100_i64)
          decoded_data.metadata.watermark_ns.should eq(1_000_i64)
          b = decoded_data.batch.not_nil!
          b.row_count.should eq(2)
          ids = b[0].as(Arrow::Int64Array)
          ids[0].should eq(10_i64)
          ids[1].should eq(20_i64)
          svcs = b[1].as(Arrow::Utf8ViewArray)
          svcs[0].should eq("api")
          svcs.null?(1).should be_true
          lats = b[2].as(Arrow::Float64Array)
          lats[0].should eq(1.5)
          lats[1].should eq(42.25)
        ensure
          decoded_data.release
          data_frame.release
        end

        # 4. Append frame (auxiliary table: "spans")
        span_batch = Arrow::RecordBatch.new(aux_schema, [
          Arrow::Int64Array.from_values([7_i64, 8_i64], pool: pool).as(Arrow::ColumnArray),
          Arrow::Utf8ViewArray.from_values(["GET /", "DB query"], pool: pool).as(Arrow::ColumnArray),
        ])
        append_frame = LiveFrame.append(span_batch, table: "spans", start_row_id: 5_i64, watermark_ns: 2_500_i64)
        decoded_append = LiveFrame.from_flight_data(Arrow::Flight::FlightData.from_proto(append_frame.to_flight_data(pool).to_proto), pool)
        begin
          decoded_append.kind.should eq(FrameKind::Append)
          decoded_append.table.should eq("spans")
          decoded_append.metadata.start_row_id.should eq(5_i64)
          decoded_append.metadata.watermark_ns.should eq(2_500_i64)
          b = decoded_append.batch.not_nil!
          b.row_count.should eq(2)
          b[0].as(Arrow::Int64Array)[1].should eq(8_i64)
          b[1].as(Arrow::Utf8ViewArray)[1].should eq("DB query")
        ensure
          decoded_append.release
          append_frame.release
        end

        # 5. Update frame
        upd_batch = make_sample_batch(schema, pool, [10_i64], ["api-v2"], [2.0])
        upd_frame = LiveFrame.update(upd_batch, row_id: 100_i64, watermark_ns: 3_000_i64)
        decoded_upd = LiveFrame.from_flight_data(Arrow::Flight::FlightData.from_proto(upd_frame.to_flight_data(pool).to_proto), pool)
        begin
          decoded_upd.kind.should eq(FrameKind::Update)
          decoded_upd.metadata.row_id.should eq(100_i64)
          decoded_upd.batch.not_nil![1].as(Arrow::Utf8ViewArray)[0].should eq("api-v2")
        ensure
          decoded_upd.release
          upd_frame.release
        end

        # 6. Expire frame (no batch payload)
        exp_frame = LiveFrame.expire(row_id: 100_i64, table: "spans", watermark_ns: 4_000_i64)
        exp_fd = Arrow::Flight::FlightData.from_proto(exp_frame.to_flight_data(pool).to_proto)
        exp_fd.data_body.should be_empty
        decoded_exp = LiveFrame.from_flight_data(exp_fd, pool)
        decoded_exp.kind.should eq(FrameKind::Expire)
        decoded_exp.table.should eq("spans")
        decoded_exp.metadata.row_id.should eq(100_i64)
        decoded_exp.metadata.watermark_ns.should eq(4_000_i64)
        decoded_exp.batch.should be_nil
        decoded_exp.release
        exp_frame.release

        # 7. Replace frame
        rep_batch = make_sample_batch(schema, pool, [99_i64], ["edge"], [0.5])
        rep_frame = LiveFrame.replace(rep_batch, table: nil, watermark_ns: 5_000_i64)
        decoded_rep = LiveFrame.from_flight_data(Arrow::Flight::FlightData.from_proto(rep_frame.to_flight_data(pool).to_proto), pool)
        begin
          decoded_rep.kind.should eq(FrameKind::Replace)
          decoded_rep.metadata.watermark_ns.should eq(5_000_i64)
          decoded_rep.batch.not_nil![0].as(Arrow::Int64Array)[0].should eq(99_i64)
        ensure
          decoded_rep.release
          rep_frame.release
        end

        # 8. Heartbeat frame
        hb_frame = LiveFrame.heartbeat(watermark_ns: 9_999_i64)
        decoded_hb = LiveFrame.from_flight_data(Arrow::Flight::FlightData.from_proto(hb_frame.to_flight_data(pool).to_proto), pool)
        decoded_hb.kind.should eq(FrameKind::Heartbeat)
        decoded_hb.metadata.watermark_ns.should eq(9_999_i64)
        decoded_hb.release
        hb_frame.release

        # 9. Warning frame
        warn_frame = LiveFrame.warning("peer_unavailable", "node-b timed out", table: "spans")
        decoded_warn = LiveFrame.from_flight_data(Arrow::Flight::FlightData.from_proto(warn_frame.to_flight_data(pool).to_proto), pool)
        decoded_warn.kind.should eq(FrameKind::Warning)
        decoded_warn.table.should eq("spans")
        decoded_warn.metadata.warning_code.should eq("peer_unavailable")
        decoded_warn.metadata.warning_message.should eq("node-b timed out")
        decoded_warn.release
        warn_frame.release

        # 10. Complete frame
        stats = QueryStats.new(rows_returned: 42_i64, execution_time_us: 1_234_i64, warning_count: 1_i64)
        comp_frame = LiveFrame.complete(stats)
        decoded_comp = LiveFrame.from_flight_data(Arrow::Flight::FlightData.from_proto(comp_frame.to_flight_data(pool).to_proto), pool)
        decoded_comp.kind.should eq(FrameKind::Complete)
        decoded_comp.metadata.stats.should eq(stats)
        decoded_comp.release
        comp_frame.release
      end
    end

    it "supports retain and idempotent release with zero memory leaks" do
      with_checked_pool do |pool|
        schema = make_sample_schema
        batch = make_sample_batch(schema, pool, [1_i64, 2_i64], ["a", "b"], [1.0, 2.0])
        f1 = LiveFrame.data(batch)
        f2 = f1.retain

        f1.release
        f1.release # idempotent second release must not underflow refcount
        f1.released?.should be_true
        pool.used_bytes.should be > 0_i64

        f2.release
        f2.release
        f2.released?.should be_true
      end
    end
  end

  describe BincodeCodec do
    it "encodes and decodes exact Rust bincode v1 bytes for all 9 SeqlMetadata variants" do
      # 0: Schema { table: None, shape: Table, columns: [ColumnDef("span_id", String, Field)], watermark_ns: 12345 }
      schema_meta = FrameMetadata.new(
        kind: FrameKind::Schema,
        table: nil,
        shape: ResponseShape::Table,
        columns: [ColumnDef.new("span_id", "Utf8View", "data")],
        watermark_ns: 12_345_i64,
      )
      schema_bytes = BincodeCodec.encode(schema_meta)
      expected_schema = Bytes[
        0x00, 0x00, 0x00, 0x00,                         # SeqlMetadata::Schema (0_u32 LE)
        0x00,                                           # table: None
        0x00, 0x00, 0x00, 0x00,                         # shape: ResponseShape::Table (0_u32 LE)
        0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, # columns.len() = 1_u64 LE
        0x07, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, # name.len() = 7_u64 LE
        0x73, 0x70, 0x61, 0x6e, 0x5f, 0x69, 0x64,       # "span_id"
        0x00, 0x00, 0x00, 0x00,                         # data_type: DataType::String (0_u32 LE)
        0x02, 0x00, 0x00, 0x00,                         # role: ColumnRole::Field (2_u32 LE)
        0x39, 0x30, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, # watermark_ns = 12345_u64 LE
      ]
      schema_bytes.should eq(expected_schema)
      decoded_schema = BincodeCodec.decode(schema_bytes)
      decoded_schema.kind.should eq(FrameKind::Schema)
      decoded_schema.table.should be_nil
      decoded_schema.shape.should eq(ResponseShape::Table)
      decoded_schema.watermark_ns.should eq(12_345_i64)
      decoded_schema.columns.should eq([ColumnDef.new("span_id", "Utf8View", "field")])

      # 1: Data { table: None } and Data { table: Some("l") }
      data_primary = BincodeCodec.encode(FrameMetadata.new(kind: FrameKind::Data, table: nil))
      data_primary.should eq(Bytes[0x01, 0x00, 0x00, 0x00, 0x00])
      BincodeCodec.decode(data_primary).should eq(FrameMetadata.new(kind: FrameKind::Data, table: nil))

      data_aux = BincodeCodec.encode(FrameMetadata.new(kind: FrameKind::Data, table: "l"))
      data_aux.should eq(Bytes[
        0x01, 0x00, 0x00, 0x00,                         # SeqlMetadata::Data (1_u32 LE)
        0x01,                                           # table: Some
        0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, # len = 1_u64 LE
        0x6c,                                           # "l"
      ])
      BincodeCodec.decode(data_aux).should eq(FrameMetadata.new(kind: FrameKind::Data, table: "l"))

      # primary_table matching encodes table as None (0_u8), auxiliary remains Some(...)
      data_primary_named = BincodeCodec.encode(
        FrameMetadata.new(kind: FrameKind::Data, table: "spans"),
        primary_table: "spans",
      )
      data_primary_named.should eq(Bytes[0x01, 0x00, 0x00, 0x00, 0x00])
      data_aux_with_primary = BincodeCodec.encode(
        FrameMetadata.new(kind: FrameKind::Data, table: "l"),
        primary_table: "spans",
      )
      data_aux_with_primary.should eq(data_aux)

      # 2: Append { table: None, start_row_id: 42, watermark_ns: 999 }
      append_meta = FrameMetadata.new(kind: FrameKind::Append, table: nil, start_row_id: 42_i64, watermark_ns: 999_i64)
      append_bytes = BincodeCodec.encode(append_meta)
      append_bytes.should eq(Bytes[
        0x02, 0x00, 0x00, 0x00,                         # SeqlMetadata::Append (2_u32 LE)
        0x00,                                           # table: None
        0x2a, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, # start_row_id = 42_u64 LE
        0xe7, 0x03, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, # watermark_ns = 999_u64 LE
      ])
      BincodeCodec.decode(append_bytes).should eq(append_meta)

      # 3: Update { table: Some("l"), row_id: 7, watermark_ns: 1234 }
      update_meta = FrameMetadata.new(kind: FrameKind::Update, table: "l", row_id: 7_i64, watermark_ns: 1_234_i64)
      update_bytes = BincodeCodec.encode(update_meta)
      update_bytes.should eq(Bytes[
        0x03, 0x00, 0x00, 0x00,                         # SeqlMetadata::Update (3_u32 LE)
        0x01,                                           # table: Some
        0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, # len = 1
        0x6c,                                           # "l"
        0x07, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, # row_id = 7_u64 LE
        0xd2, 0x04, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, # watermark_ns = 1234_u64 LE
      ])
      BincodeCodec.decode(update_bytes).should eq(update_meta)

      # 4: Expire { table: Some("stacks"), row_id: 7, watermark_ns: 111 }
      expire_meta = FrameMetadata.new(kind: FrameKind::Expire, table: "stacks", row_id: 7_i64, watermark_ns: 111_i64)
      expire_bytes = BincodeCodec.encode(expire_meta)
      expire_bytes.should eq(Bytes[
        0x04, 0x00, 0x00, 0x00,                         # SeqlMetadata::Expire (4_u32 LE)
        0x01,                                           # table: Some
        0x06, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, # len = 6
        0x73, 0x74, 0x61, 0x63, 0x6b, 0x73,             # "stacks"
        0x07, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, # row_id = 7_u64 LE
        0x6f, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, # watermark_ns = 111_u64 LE
      ])
      BincodeCodec.decode(expire_bytes).should eq(expire_meta)

      # 5: Replace { table: Some("frames"), watermark_ns: 42 }
      replace_meta = FrameMetadata.new(kind: FrameKind::Replace, table: "frames", watermark_ns: 42_i64)
      replace_bytes = BincodeCodec.encode(replace_meta)
      replace_bytes.should eq(Bytes[
        0x05, 0x00, 0x00, 0x00,                         # SeqlMetadata::Replace (5_u32 LE)
        0x01,                                           # table: Some
        0x06, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, # len = 6
        0x66, 0x72, 0x61, 0x6d, 0x65, 0x73,             # "frames"
        0x2a, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, # watermark_ns = 42_u64 LE
      ])
      BincodeCodec.decode(replace_bytes).should eq(replace_meta)

      # 6: Heartbeat { watermark_ns: 77 }
      hb_meta = FrameMetadata.new(kind: FrameKind::Heartbeat, watermark_ns: 77_i64)
      hb_bytes = BincodeCodec.encode(hb_meta)
      hb_bytes.should eq(Bytes[
        0x06, 0x00, 0x00, 0x00,                         # SeqlMetadata::Heartbeat (6_u32 LE)
        0x4d, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, # watermark_ns = 77_u64 LE
      ])
      BincodeCodec.decode(hb_bytes).should eq(hb_meta)

      # 7: Complete { stats: QueryStats { execution_time_us: 500, rows_scanned: 1000, bytes_read: 4096, rows_returned: 10, warning_count: 2 } }
      stats = QueryStats.new(
        rows_returned: 10_i64,
        execution_time_us: 500_i64,
        warning_count: 2_i64,
        rows_scanned: 1_000_i64,
        bytes_read: 4_096_i64,
      )
      complete_meta = FrameMetadata.new(kind: FrameKind::Complete, stats: stats)
      complete_bytes = BincodeCodec.encode(complete_meta)
      complete_bytes.should eq(Bytes[
        0x07, 0x00, 0x00, 0x00,                         # SeqlMetadata::Complete (7_u32 LE)
        0xf4, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, # execution_time_us = 500_u64 LE
        0xe8, 0x03, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, # rows_scanned = 1000_u64 LE
        0x00, 0x10, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, # bytes_read = 4096_u64 LE
        0x0a, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, # rows_returned = 10_u64 LE
        0x02, 0x00, 0x00, 0x00,                         # warning_count = 2_u32 LE
      ])
      BincodeCodec.decode(complete_bytes).should eq(complete_meta)

      # 8: Warning { code: 1, message: "truncated" }
      warn_meta = FrameMetadata.new(kind: FrameKind::Warning, warning_code: "1", warning_message: "truncated")
      warn_bytes = BincodeCodec.encode(warn_meta)
      warn_bytes.should eq(Bytes[
        0x08, 0x00, 0x00, 0x00,                               # SeqlMetadata::Warning (8_u32 LE)
        0x01, 0x00, 0x00, 0x00,                               # code = 1_u32 LE
        0x09, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,       # message.len() = 9_u64 LE
        0x74, 0x72, 0x75, 0x6e, 0x63, 0x61, 0x74, 0x65, 0x64, # "truncated"
      ])
      decoded_warn = BincodeCodec.decode(warn_bytes)
      decoded_warn.kind.should eq(FrameKind::Warning)
      decoded_warn.warning_code.should eq("slow_query")
      decoded_warn.warning_message.should eq("truncated")
    end

    it "maps all ResponseShape, SeqlDataType (including List & Struct), ColumnRole, and WarningCode discriminants accurately" do
      # ResponseShape: verify exact Rust discriminants (TraceTree=3, TraceTimeline=4)
      shape_pairs = [
        {ResponseShape::Table, 0_u32},
        {ResponseShape::TimeSeries, 1_u32},
        {ResponseShape::Heatmap, 2_u32},
        {ResponseShape::TraceTree, 3_u32},
        {ResponseShape::TraceTimeline, 4_u32},
        {ResponseShape::PatternGroups, 5_u32},
        {ResponseShape::Scalar, 6_u32},
      ]
      shape_pairs.each do |shape, expected_tag|
        BincodeCodec.response_shape_to_u32(shape).should eq(expected_tag)
        BincodeCodec.u32_to_response_shape(expected_tag).should eq(shape)
        encoded = BincodeCodec.encode(FrameMetadata.new(kind: FrameKind::Schema, shape: shape, columns: [] of ColumnDef))
        IO::ByteFormat::LittleEndian.decode(UInt32, encoded[5, 4]).should eq(expected_tag)
        BincodeCodec.decode(encoded).shape.should eq(shape)
      end

      # ColumnRole: verify all 7 roles + "data" -> Field (2)
      role_pairs = [
        {"group_key", 0_u32, "group_key"},
        {"aggregation", 1_u32, "aggregation"},
        {"field", 2_u32, "field"},
        {"data", 2_u32, "field"},
        {"computed", 3_u32, "computed"},
        {"navigation", 4_u32, "navigation"},
        {"trace_group", 5_u32, "trace_group"},
        {"row_id", 6_u32, "row_id"},
      ]
      role_pairs.each do |input_role, expected_tag, decoded_role|
        BincodeCodec.column_role_to_u32(input_role).should eq(expected_tag)
        BincodeCodec.u32_to_column_role(expected_tag).should eq(decoded_role)
      end

      # SeqlDataType: verify all 12 variants including nested List and Struct (both <...> and (...) syntax)
      cols = [
        ColumnDef.new("c_str", "Utf8View", "field"),
        ColumnDef.new("c_i64", "Int64", "group_key"),
        ColumnDef.new("c_i32", "Int32", "field"),
        ColumnDef.new("c_u64", "UInt64", "aggregation"),
        ColumnDef.new("c_u32", "UInt32", "field"),
        ColumnDef.new("c_f64", "Float64", "computed"),
        ColumnDef.new("c_f32", "Float32", "field"),
        ColumnDef.new("c_bool", "Boolean", "field"),
        ColumnDef.new("c_ts", "Timestamp(Nanosecond)", "navigation"),
        ColumnDef.new("c_dur", "Duration(Nanosecond)", "trace_group"),
        ColumnDef.new("c_status", "Status", "field"),
        ColumnDef.new("c_kind", "SpanKind", "field"),
        ColumnDef.new("c_sev", "Severity", "field"),
        ColumnDef.new("c_list", "List(Int64)", "field"),
        ColumnDef.new("c_struct", "Struct(k: Utf8View, v: List(Float64))", "row_id"),
      ]
      encoded = BincodeCodec.encode(FrameMetadata.new(kind: FrameKind::Schema, shape: ResponseShape::TraceTimeline, columns: cols, watermark_ns: 77_i64))
      decoded = BincodeCodec.decode(encoded)
      decoded.shape.should eq(ResponseShape::TraceTimeline)
      decoded_cols = decoded.columns.not_nil!
      decoded_cols.size.should eq(cols.size)
      decoded_cols[0].should eq(ColumnDef.new("c_str", "Utf8View", "field"))
      decoded_cols[1].should eq(ColumnDef.new("c_i64", "Int64", "group_key"))
      decoded_cols[2].should eq(ColumnDef.new("c_i32", "Int32", "field"))
      decoded_cols[3].should eq(ColumnDef.new("c_u64", "UInt64", "aggregation"))
      decoded_cols[4].should eq(ColumnDef.new("c_u32", "UInt32", "field"))
      decoded_cols[5].should eq(ColumnDef.new("c_f64", "Float64", "computed"))
      decoded_cols[6].should eq(ColumnDef.new("c_f32", "Float32", "field"))
      decoded_cols[7].should eq(ColumnDef.new("c_bool", "Boolean", "field"))
      decoded_cols[8].should eq(ColumnDef.new("c_ts", "Timestamp(Nanosecond)", "navigation"))
      decoded_cols[9].should eq(ColumnDef.new("c_dur", "Duration(Nanosecond)", "trace_group"))
      decoded_cols[10].should eq(ColumnDef.new("c_status", "Status", "field"))
      decoded_cols[11].should eq(ColumnDef.new("c_kind", "SpanKind", "field"))
      decoded_cols[12].should eq(ColumnDef.new("c_sev", "Severity", "field"))
      decoded_cols[13].should eq(ColumnDef.new("c_list", "List<Int64>", "field"))
      decoded_cols[14].should eq(ColumnDef.new("c_struct", "Struct<k: Utf8View, v: List<Float64>>", "row_id"))

      # Re-encoding decoded columns produces byte-for-byte identical output
      BincodeCodec.encode(decoded).should eq(encoded)

      # Strict v1_only encoding suppresses the QLV2 trailer and keeps v1 widening
      v1_bytes = BincodeCodec.encode(
        FrameMetadata.new(kind: FrameKind::Schema, shape: ResponseShape::TraceTimeline, columns: cols, watermark_ns: 77_i64),
        v1_only: true,
      )
      v1_dec = BincodeCodec.decode(v1_bytes)
      v1_cols = v1_dec.columns.not_nil!
      v1_cols[2].data_type.should eq("Int64")
      v1_cols[4].data_type.should eq("UInt64")
      v1_cols[6].data_type.should eq("Float64")

      # WarningCode mappings
      BincodeCodec.warning_code_to_u32("result_truncated").should eq(0_u32)
      BincodeCodec.warning_code_to_u32("slow_query").should eq(1_u32)
      BincodeCodec.warning_code_to_u32("approximate_result").should eq(2_u32)
      BincodeCodec.warning_code_to_u32("schema_resolution_fallback").should eq(3_u32)
      BincodeCodec.warning_code_to_u32("execution_error").should eq(4_u32)
      BincodeCodec.warning_code_to_u32("peer_unavailable").should eq(5_u32)
      BincodeCodec.warning_code_to_u32("42").should eq(42_u32)
      BincodeCodec.warning_code_to_u32("unrecognized_warning").should eq(1_u32)
      BincodeCodec.warning_code_to_u32(nil).should eq(1_u32)
      BincodeCodec.u32_to_warning_code(42_u32).should eq("42")

      # Truncated / invalid payloads raise QueryFlow::Error cleanly
      expect_raises(QueryFlow::Error) { BincodeCodec.decode(Bytes.empty) }
      expect_raises(QueryFlow::Error) { BincodeCodec.decode(Bytes[0x99, 0x00, 0x00, 0x00]) }
      expect_raises(QueryFlow::Error) { BincodeCodec.decode(Bytes[0x01, 0x00, 0x00, 0x00, 0x02]) }
      expect_raises(QueryFlow::Error) { BincodeCodec.decode(Bytes[0x08, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0xff, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00]) }
    end

    it "round-trips all 9 LiveFrame variants via WireFormat::Bincode and auto-detects in LiveFrame.from_flight_data with zero leaks" do
      with_checked_pool do |pool|
        schema = make_sample_schema
        aux_schema = Arrow::Schema.new([
          Arrow::Field.new("log_id", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("body", Arrow::DataType.utf8_view, nullable: true),
        ])

        # 1. Schema frame (primary table normalized to None via primary_table: "spans")
        cols = [
          ColumnDef.new("id", "Int64", "group_key"),
          ColumnDef.new("service", "Utf8View", "data"),
          ColumnDef.new("latency_ms", "Float64", "aggregation"),
        ]
        schema_frame = LiveFrame.schema(schema, shape: ResponseShape::TraceTree, table: "spans", columns: cols, watermark_ns: 12_345_i64)
        schema_fd = schema_frame.to_flight_data(pool, WireFormat::Bincode, primary_table: "spans")
        schema_fd.data_header.should be_empty
        schema_fd.data_body.should be_empty
        schema_fd.app_metadata[0].should eq(0x00_u8)

        decoded_schema = LiveFrame.from_flight_data(Arrow::Flight::FlightData.from_proto(schema_fd.to_proto), pool)
        begin
          decoded_schema.kind.should eq(FrameKind::Schema)
          decoded_schema.table.should be_nil
          decoded_schema.metadata.shape.should eq(ResponseShape::TraceTree)
          decoded_schema.metadata.watermark_ns.should eq(12_345_i64)
          decoded_schema.batch.should be_nil
          synth_schema = decoded_schema.schema.not_nil!
          synth_schema.fields.map(&.name).should eq(["id", "service", "latency_ms"])
          synth_schema.fields.map(&.data_type).should eq([
            Arrow::DataType.int64,
            Arrow::DataType.utf8_view,
            Arrow::DataType.float64,
          ])
        ensure
          decoded_schema.release
          schema_frame.release
        end

        # Schema frame without explicit columns auto-synthesizes columns from @schema
        auto_schema_frame = LiveFrame.schema(aux_schema, shape: ResponseShape::Table, table: "l")
        auto_schema_fd = auto_schema_frame.to_flight_data(pool, WireFormat::Bincode, primary_table: "spans")
        auto_schema_fd.data_body.should be_empty
        decoded_auto_schema = LiveFrame.from_flight_data(Arrow::Flight::FlightData.from_proto(auto_schema_fd.to_proto), pool)
        begin
          decoded_auto_schema.table.should eq("l")
          decoded_auto_schema.schema.not_nil!.fields.map(&.name).should eq(["log_id", "body"])
        ensure
          decoded_auto_schema.release
          auto_schema_frame.release
        end

        # 2. Data frame (primary table -> None, Arrow IPC stream in data_body)
        data_batch = make_sample_batch(schema, pool, [10_i64, 20_i64], ["api", nil], [1.5, 42.25])
        data_frame = LiveFrame.data(data_batch, table: "spans")
        data_fd = data_frame.to_flight_data(pool, WireFormat::Bincode, primary_table: "spans")
        data_fd.data_header.should be_empty
        IO::ByteFormat::LittleEndian.decode(UInt32, data_fd.data_body[0, 4]).should eq(0xFFFFFFFF_u32)
        decoded_data = LiveFrame.from_flight_data(Arrow::Flight::FlightData.from_proto(data_fd.to_proto), pool)
        begin
          decoded_data.kind.should eq(FrameKind::Data)
          decoded_data.table.should be_nil
          b = decoded_data.batch.not_nil!
          b.row_count.should eq(2)
          b[0].as(Arrow::Int64Array)[0].should eq(10_i64)
          b[0].as(Arrow::Int64Array)[1].should eq(20_i64)
          b[1].as(Arrow::Utf8ViewArray)[0].should eq("api")
          b[1].as(Arrow::Utf8ViewArray).null?(1).should be_true
          b[2].as(Arrow::Float64Array)[1].should eq(42.25)
        ensure
          decoded_data.release
          data_frame.release
        end

        # 3. Append frame (auxiliary table "l")
        log_batch = Arrow::RecordBatch.new(aux_schema, [
          Arrow::Int64Array.from_values([101_i64], pool: pool).as(Arrow::ColumnArray),
          Arrow::Utf8ViewArray.from_nullable(["hello"], pool: pool).as(Arrow::ColumnArray),
        ])
        append_frame = LiveFrame.append(log_batch, table: "l", start_row_id: 50_i64, watermark_ns: 2_500_i64)
        append_fd = append_frame.to_flight_data(pool, WireFormat::Bincode, primary_table: "spans")
        append_fd.data_header.should be_empty
        append_fd.data_body.should_not be_empty
        decoded_append = LiveFrame.from_flight_data(Arrow::Flight::FlightData.from_proto(append_fd.to_proto), pool)
        begin
          decoded_append.kind.should eq(FrameKind::Append)
          decoded_append.table.should eq("l")
          decoded_append.metadata.start_row_id.should eq(50_i64)
          decoded_append.metadata.watermark_ns.should eq(2_500_i64)
          decoded_append.batch.not_nil![0].as(Arrow::Int64Array)[0].should eq(101_i64)
          decoded_append.batch.not_nil![1].as(Arrow::Utf8ViewArray)[0].should eq("hello")
        ensure
          decoded_append.release
          append_frame.release
        end

        # 4. Update frame
        upd_batch = make_sample_batch(schema, pool, [10_i64], ["api-v2"], [2.0])
        upd_frame = LiveFrame.update(upd_batch, row_id: 100_i64, table: nil, watermark_ns: 3_000_i64)
        upd_fd = upd_frame.to_flight_data(pool, WireFormat::Bincode)
        upd_fd.data_header.should be_empty
        upd_fd.data_body.should_not be_empty
        decoded_upd = LiveFrame.from_flight_data(Arrow::Flight::FlightData.from_proto(upd_fd.to_proto), pool)
        begin
          decoded_upd.kind.should eq(FrameKind::Update)
          decoded_upd.table.should be_nil
          decoded_upd.metadata.row_id.should eq(100_i64)
          decoded_upd.metadata.watermark_ns.should eq(3_000_i64)
          decoded_upd.batch.not_nil![1].as(Arrow::Utf8ViewArray)[0].should eq("api-v2")
        ensure
          decoded_upd.release
          upd_frame.release
        end

        # 5. Expire frame (empty data_header and data_body)
        exp_frame = LiveFrame.expire(row_id: 100_i64, table: "l", watermark_ns: 4_000_i64)
        exp_fd = exp_frame.to_flight_data(pool, WireFormat::Bincode, primary_table: "spans")
        exp_fd.data_header.should be_empty
        exp_fd.data_body.should be_empty
        decoded_exp = LiveFrame.from_flight_data(Arrow::Flight::FlightData.from_proto(exp_fd.to_proto), pool)
        decoded_exp.kind.should eq(FrameKind::Expire)
        decoded_exp.table.should eq("l")
        decoded_exp.metadata.row_id.should eq(100_i64)
        decoded_exp.metadata.watermark_ns.should eq(4_000_i64)
        decoded_exp.batch.should be_nil
        decoded_exp.release
        exp_frame.release

        # 6. Replace frame
        rep_batch = make_sample_batch(schema, pool, [99_i64], ["edge"], [0.5])
        rep_frame = LiveFrame.replace(rep_batch, table: "l", watermark_ns: 5_000_i64)
        rep_fd = rep_frame.to_flight_data(pool, WireFormat::Bincode, primary_table: "spans")
        rep_fd.data_header.should be_empty
        rep_fd.data_body.should_not be_empty
        decoded_rep = LiveFrame.from_flight_data(Arrow::Flight::FlightData.from_proto(rep_fd.to_proto), pool)
        begin
          decoded_rep.kind.should eq(FrameKind::Replace)
          decoded_rep.table.should eq("l")
          decoded_rep.metadata.watermark_ns.should eq(5_000_i64)
          decoded_rep.batch.not_nil![0].as(Arrow::Int64Array)[0].should eq(99_i64)
        ensure
          decoded_rep.release
          rep_frame.release
        end

        # 7. Heartbeat frame (empty data_header and data_body)
        hb_frame = LiveFrame.heartbeat(watermark_ns: 9_999_i64)
        hb_fd = hb_frame.to_flight_data(pool, WireFormat::Bincode)
        hb_fd.data_header.should be_empty
        hb_fd.data_body.should be_empty
        decoded_hb = LiveFrame.from_flight_data(Arrow::Flight::FlightData.from_proto(hb_fd.to_proto), pool)
        decoded_hb.kind.should eq(FrameKind::Heartbeat)
        decoded_hb.metadata.watermark_ns.should eq(9_999_i64)
        decoded_hb.release
        hb_frame.release

        # 8. Complete frame (empty data_header and data_body)
        stats = QueryStats.new(
          rows_returned: 42_i64,
          execution_time_us: 1_234_i64,
          warning_count: 3_i64,
          rows_scanned: 10_000_i64,
          bytes_read: 65_536_i64,
        )
        comp_frame = LiveFrame.complete(stats)
        comp_fd = comp_frame.to_flight_data(pool, WireFormat::Bincode)
        comp_fd.data_header.should be_empty
        comp_fd.data_body.should be_empty
        decoded_comp = LiveFrame.from_flight_data(Arrow::Flight::FlightData.from_proto(comp_fd.to_proto), pool)
        decoded_comp.kind.should eq(FrameKind::Complete)
        decoded_comp.metadata.stats.should eq(stats)
        decoded_comp.release
        comp_frame.release

        # 9. Warning frame (empty data_header and data_body)
        warn_frame = LiveFrame.warning("peer_unavailable", "node-b timed out")
        warn_fd = warn_frame.to_flight_data(pool, WireFormat::Bincode)
        warn_fd.data_header.should be_empty
        warn_fd.data_body.should be_empty
        decoded_warn = LiveFrame.from_flight_data(Arrow::Flight::FlightData.from_proto(warn_fd.to_proto), pool)
        decoded_warn.kind.should eq(FrameKind::Warning)
        decoded_warn.metadata.warning_code.should eq("peer_unavailable")
        decoded_warn.metadata.warning_message.should eq("node-b timed out")
        decoded_warn.release
        warn_frame.release
      end
    end
  end

  describe HeartbeatEmitter do
    it "emits periodic Heartbeat frames with live watermarks until stopped" do
      sender, stream = LiveStream.pipe(capacity: 8)
      emitter = HeartbeatEmitter.new(sender, interval: 15.milliseconds, initial_watermark_ns: 100_i64)
      emitter.start

      f1 = stream.next_frame.not_nil!
      f1.kind.should eq(FrameKind::Heartbeat)
      f1.metadata.watermark_ns.should eq(100_i64)
      f1.release

      emitter.update_watermark(500_i64)
      seen_updated = false
      10.times do
        f = stream.next_frame.not_nil!
        f.kind.should eq(FrameKind::Heartbeat)
        if f.metadata.watermark_ns == 500_i64
          seen_updated = true
          f.release
          break
        end
        f.release
      end
      seen_updated.should be_true

      emitter.stop
      sender.finish
      stream.close
    end
  end

  describe StreamMultiplexer do
    it "merges 3 snapshot legs with Schema deduplication per table, combined Complete stats, and zero leaks" do
      with_checked_pool do |pool|
        primary_schema = make_sample_schema
        aux_schema = Arrow::Schema.new([
          Arrow::Field.new("span_id", Arrow::DataType.int64, nullable: false),
        ])

        leg1 = LiveStream.spawn(capacity: 4) do |sender|
          sender.send(LiveFrame.schema(primary_schema, shape: ResponseShape::Table))
          sender.send(LiveFrame.schema(aux_schema, shape: ResponseShape::TraceTimeline, table: "spans"))
          sender.send(LiveFrame.data(make_sample_batch(primary_schema, pool, [1_i64, 2_i64], ["a", "b"], [1.0, 2.0])))
          sender.send(LiveFrame.complete(QueryStats.new(rows_returned: 2_i64, execution_time_us: 120_i64, warning_count: 0_i64)))
        end

        leg2 = LiveStream.spawn(capacity: 4) do |sender|
          sender.send(LiveFrame.schema(primary_schema, shape: ResponseShape::Table))
          sender.send(LiveFrame.schema(aux_schema, shape: ResponseShape::TraceTimeline, table: "spans"))
          sender.send(LiveFrame.data(make_sample_batch(primary_schema, pool, [3_i64, 4_i64, 5_i64], ["c", "d", "e"], [3.0, 4.0, 5.0])))
          sender.send(LiveFrame.warning("partial_cache", "cache miss on segment 2"))
          sender.send(LiveFrame.complete(QueryStats.new(rows_returned: 3_i64, execution_time_us: 450_i64, warning_count: 1_i64)))
        end

        leg3 = LiveStream.spawn(capacity: 4) do |sender|
          sender.send(LiveFrame.schema(primary_schema, shape: ResponseShape::Table))
          span_batch = Arrow::RecordBatch.new(aux_schema, [
            Arrow::Int64Array.from_values([99_i64], pool: pool).as(Arrow::ColumnArray),
          ])
          sender.send(LiveFrame.data(span_batch, table: "spans"))
          sender.send(LiveFrame.data(make_sample_batch(primary_schema, pool, [6_i64], ["f"], [6.0])))
          sender.send(LiveFrame.complete(QueryStats.new(rows_returned: 2_i64, execution_time_us: 310_i64, warning_count: 2_i64)))
        end

        merged = StreamMultiplexer.merge_legs([leg1, leg2, leg3], live: false)
        frames = merged.collect_frames
        begin
          primary_schemas = frames.select { |f| f.kind.schema? && f.table.nil? }
          aux_schemas = frames.select { |f| f.kind.schema? && f.table == "spans" }
          primary_schemas.size.should eq(1)
          aux_schemas.size.should eq(1)

          primary_ids = [] of Int64
          frames.each do |f|
            if f.kind.data? && f.table.nil?
              arr = f.batch.not_nil![0].as(Arrow::Int64Array)
              arr.length.times { |i| primary_ids << arr[i].not_nil! }
            end
          end
          primary_ids.sort!.should eq([1_i64, 2_i64, 3_i64, 4_i64, 5_i64, 6_i64])

          aux_data = frames.select { |f| f.kind.data? && f.table == "spans" }
          aux_data.size.should eq(1)
          aux_data[0].batch.not_nil![0].as(Arrow::Int64Array)[0].should eq(99_i64)

          warnings = frames.select(&.kind.warning?)
          warnings.size.should eq(1)
          warnings[0].metadata.warning_code.should eq("partial_cache")

          completes = frames.select(&.kind.complete?)
          completes.size.should eq(1)
          stats = completes[0].metadata.stats.not_nil!
          stats.rows_returned.should eq(7_i64)
          stats.execution_time_us.should eq(450_i64)
          stats.warning_count.should eq(3_i64)
        ensure
          frames.each(&.release)
        end
      end
    end

    it "merges 2 live legs with interleaved Append + Heartbeat and releases all batches cleanly on early close" do
      with_checked_pool do |pool|
        schema = make_sample_schema
        stop_producers = Atomic(Bool).new(false)
        prod_done = Channel(Nil).new(2)

        leg1_sender, leg1 = LiveStream.pipe(capacity: 2)
        hb1 = HeartbeatEmitter.new(leg1_sender, interval: 10.milliseconds, initial_watermark_ns: 1_000_i64).start
        spawn do
          begin
            leg1_sender.send(LiveFrame.schema(schema, shape: ResponseShape::Table))
            i = 0_i64
            while !stop_producers.get && !leg1_sender.cancelled?
              b = make_sample_batch(schema, pool, [i], ["leg1"], [1.0])
              break unless leg1_sender.send(LiveFrame.append(b, start_row_id: i, watermark_ns: 1_000_i64 + i))
              i += 1
              Fiber.yield
            end
          ensure
            hb1.stop
            leg1_sender.finish
            prod_done.send(nil)
          end
        end

        leg2_sender, leg2 = LiveStream.pipe(capacity: 2)
        hb2 = HeartbeatEmitter.new(leg2_sender, interval: 10.milliseconds, initial_watermark_ns: 2_000_i64).start
        spawn do
          begin
            leg2_sender.send(LiveFrame.schema(schema, shape: ResponseShape::Table))
            i = 1000_i64
            while !stop_producers.get && !leg2_sender.cancelled?
              b = make_sample_batch(schema, pool, [i], ["leg2"], [2.0])
              break unless leg2_sender.send(LiveFrame.append(b, start_row_id: i, watermark_ns: 2_000_i64 + i))
              i += 1
              Fiber.yield
            end
          ensure
            hb2.stop
            leg2_sender.finish
            prod_done.send(nil)
          end
        end

        merged = StreamMultiplexer.merge_legs([leg1, leg2], live: true, capacity: 4)

        schema_count = 0
        append_count = 0
        heartbeat_count = 0
        saw_leg1 = false
        saw_leg2 = false

        begin
          while (frame = merged.next_frame)
            begin
              case frame.kind
              when FrameKind::Schema
                schema_count += 1
              when FrameKind::Append
                append_count += 1
                svc = frame.batch.not_nil![1].as(Arrow::Utf8ViewArray)[0]
                saw_leg1 = true if svc == "leg1"
                saw_leg2 = true if svc == "leg2"
              when FrameKind::Heartbeat
                heartbeat_count += 1
              when FrameKind::Complete
                fail "Live stream must not emit Complete"
              end
            ensure
              frame.release
            end

            break if saw_leg1 && saw_leg2 && heartbeat_count >= 1 && append_count >= 4
          end
        ensure
          stop_producers.set(true)
          merged.close
          2.times { prod_done.receive }
        end

        schema_count.should eq(1)
        append_count.should be >= 4
        heartbeat_count.should be >= 1
        saw_leg1.should be_true
        saw_leg2.should be_true
      end
    end

    it "handles empty leg arrays cleanly for both snapshot and live modes" do
      snap_frames = StreamMultiplexer.merge_legs([] of LiveStream, live: false).collect_frames
      snap_frames.size.should eq(1)
      snap_frames[0].kind.should eq(FrameKind::Complete)
      snap_frames[0].metadata.stats.should eq(QueryStats.new)
      snap_frames.each(&.release)

      live_frames = StreamMultiplexer.merge_legs([] of LiveStream, live: true).collect_frames
      live_frames.should be_empty
    end
  end

  describe TableViewStrategy do
    it "transforms a LiveStream into Ready, RowsAppended, RowsExpired, TableReplaced, Heartbeat, and Warning ViewDeltas" do
      with_checked_pool do |pool|
        schema = make_sample_schema

        stream = LiveStream.spawn(capacity: 8) do |sender|
          sender.send(LiveFrame.schema(schema, shape: ResponseShape::Table))
          sender.send(LiveFrame.data(make_sample_batch(schema, pool, [1_i64, 2_i64], ["svc-a", "svc-b"], [10.0, 20.0]), start_row_id: 0_i64, watermark_ns: 100_i64))
          sender.send(LiveFrame.append(make_sample_batch(schema, pool, [3_i64], ["svc-c"], [30.0]), start_row_id: 2_i64, watermark_ns: 200_i64))
          sender.send(LiveFrame.expire(row_id: 0_i64, watermark_ns: 300_i64))
          sender.send(LiveFrame.replace(make_sample_batch(schema, pool, [10_i64], ["svc-z"], [5.0]), watermark_ns: 400_i64))
          sender.send(LiveFrame.heartbeat(watermark_ns: 500_i64))
          sender.send(LiveFrame.warning("truncated", "display cap reached"))
          sender.send(LiveFrame.complete(QueryStats.new(rows_returned: 4_i64)))
        end

        strategy = TableViewStrategy.new
        delta_ch = strategy.transform(stream)

        deltas = [] of ViewDelta
        begin
          while (delta = delta_ch.receive?)
            deltas << delta
          end

          deltas.map(&.kind).should eq([
            ViewDeltaKind::Ready,
            ViewDeltaKind::RowsAppended,
            ViewDeltaKind::RowsAppended,
            ViewDeltaKind::RowsExpired,
            ViewDeltaKind::TableReplaced,
            ViewDeltaKind::Heartbeat,
            ViewDeltaKind::Warning,
          ])

          deltas[0].shape.should eq(ResponseShape::Table)
          deltas[0].schema.not_nil!.fields.map(&.name).should eq(["id", "service", "latency_ms"])

          deltas[1].row_id.should eq(0_i64)
          deltas[1].batch.not_nil!.row_count.should eq(2)

          deltas[2].row_id.should eq(2_i64)
          deltas[2].batch.not_nil![0].as(Arrow::Int64Array)[0].should eq(3_i64)

          deltas[3].row_id.should eq(0_i64)
          deltas[3].watermark_ns.should eq(300_i64)

          deltas[4].batch.not_nil![0].as(Arrow::Int64Array)[0].should eq(10_i64)

          deltas[5].watermark_ns.should eq(500_i64)

          deltas[6].warning_code.should eq("truncated")
          deltas[6].message.should eq("display cap reached")
        ensure
          deltas.each(&.release)
        end
      end
    end

    it "releases buffered batches cleanly when UI consumer closes the ViewDelta channel early" do
      with_checked_pool do |pool|
        schema = make_sample_schema
        prod_done = Channel(Nil).new(1)

        stream = LiveStream.spawn(capacity: 2) do |sender|
          begin
            sender.send(LiveFrame.schema(schema, shape: ResponseShape::Table))
            20.times do |i|
              b = make_sample_batch(schema, pool, [i.to_i64], ["svc"], [1.0])
              break unless sender.send(LiveFrame.append(b, start_row_id: i.to_i64))
            end
          ensure
            prod_done.send(nil)
          end
        end

        delta_ch = TableViewStrategy.new.transform(stream, capacity: 2)
        first = delta_ch.receive?.not_nil!
        first.kind.should eq(ViewDeltaKind::Ready)
        first.release

        second = delta_ch.receive?.not_nil!
        second.kind.should eq(ViewDeltaKind::RowsAppended)
        second.release

        # Close UI channel early and drain any buffered deltas
        delta_ch.close
        loop do
          begin
            d = delta_ch.receive
            d.try(&.release)
          rescue Channel::ClosedError
            break
          end
        end
        prod_done.receive
        Fiber.yield
      end
    end
  end

  describe ClusterQueryCoordinator do
    it "scatters and gathers across a live 2-node ClusterMembership with local_cold running once" do
      with_checked_pool do |pool|
        node_a = Cluster::ClusterMembership.join(
          Cluster::ClusterConfig.new(
            node_id: "node-a",
            cluster_id: "live-flight-2node",
            gossip_listen_addr: "127.0.0.1:0",
            query_addr: "127.0.0.1:5301",
            gossip_interval: 40.milliseconds,
            dead_node_timeout: 5.seconds,
          )
        )
        node_b = Cluster::ClusterMembership.join(
          Cluster::ClusterConfig.new(
            node_id: "node-b",
            cluster_id: "live-flight-2node",
            gossip_listen_addr: "127.0.0.1:0",
            query_addr: "127.0.0.1:5302",
            seeds: Cluster::SeedSource.static([node_a.gossip_addr]),
            gossip_interval: 40.milliseconds,
            dead_node_timeout: 5.seconds,
          )
        )

        begin
          discovered = wait_until(3.seconds) { node_a.live_peers.any? { |p| p.node_id == "node-b" } }
          discovered.should be_true

          schema = make_sample_schema
          cold_invocations = Atomic(Int32).new(0)
          remote_peers_called = [] of String
          peer_mutex = Mutex.new

          coordinator = ClusterQueryCoordinator.new(node_a, leg_timeout: 2.seconds)
          stream = coordinator.scatter_gather(
            live: false,
            local_cold: -> do
              cold_invocations.add(1)
              LiveStream.spawn do |s|
                s.send(LiveFrame.schema(schema, shape: ResponseShape::Table))
                s.send(LiveFrame.data(make_sample_batch(schema, pool, [1_i64, 2_i64], ["cold", "cold"], [5.0, 6.0])))
                s.send(LiveFrame.complete(QueryStats.new(rows_returned: 2_i64, execution_time_us: 200_i64)))
              end
            end,
            local_hot: -> do
              LiveStream.spawn do |s|
                s.send(LiveFrame.schema(schema, shape: ResponseShape::Table))
                s.send(LiveFrame.data(make_sample_batch(schema, pool, [3_i64], ["node-a-hot"], [1.2])))
                s.send(LiveFrame.complete(QueryStats.new(rows_returned: 1_i64, execution_time_us: 50_i64)))
              end
            end,
            remote_hot: ->(peer : Cluster::PeerInfo) do
              peer_mutex.synchronize { remote_peers_called << peer.node_id }
              LiveStream.spawn do |s|
                s.send(LiveFrame.schema(schema, shape: ResponseShape::Table))
                s.send(LiveFrame.data(make_sample_batch(schema, pool, [4_i64, 5_i64], [peer.node_id, peer.node_id], [2.5, 3.5])))
                s.send(LiveFrame.complete(QueryStats.new(rows_returned: 2_i64, execution_time_us: 350_i64)))
              end
            end,
          )

          frames = stream.collect_frames
          begin
            cold_invocations.get.should eq(1)
            remote_peers_called.should eq(["node-b"])

            frames.count(&.kind.schema?).should eq(1)

            ids = [] of Int64
            frames.each do |f|
              if f.kind.data?
                col = f.batch.not_nil![0].as(Arrow::Int64Array)
                col.length.times { |i| ids << col[i].not_nil! }
              end
            end
            ids.sort!.should eq([1_i64, 2_i64, 3_i64, 4_i64, 5_i64])

            completes = frames.select(&.kind.complete?)
            completes.size.should eq(1)
            stats = completes[0].metadata.stats.not_nil!
            stats.rows_returned.should eq(5_i64)
            stats.execution_time_us.should eq(350_i64)
            stats.warning_count.should eq(0_i64)
          ensure
            frames.each(&.release)
          end
        ensure
          node_b.shutdown
          node_a.shutdown
        end
      end
    end

    it "emits peer_unavailable Warning and returns partial results when a remote peer fails or times out" do
      with_checked_pool do |pool|
        node_a = Cluster::ClusterMembership.join(
          Cluster::ClusterConfig.new(
            node_id: "node-a",
            cluster_id: "live-flight-failover",
            gossip_listen_addr: "127.0.0.1:0",
            query_addr: "127.0.0.1:5401",
            gossip_interval: 40.milliseconds,
            dead_node_timeout: 5.seconds,
          )
        )
        node_b = Cluster::ClusterMembership.join(
          Cluster::ClusterConfig.new(
            node_id: "node-b",
            cluster_id: "live-flight-failover",
            gossip_listen_addr: "127.0.0.1:0",
            query_addr: "127.0.0.1:5402",
            seeds: Cluster::SeedSource.static([node_a.gossip_addr]),
            gossip_interval: 40.milliseconds,
            dead_node_timeout: 5.seconds,
          )
        )
        node_c = Cluster::ClusterMembership.join(
          Cluster::ClusterConfig.new(
            node_id: "node-c",
            cluster_id: "live-flight-failover",
            gossip_listen_addr: "127.0.0.1:0",
            query_addr: "127.0.0.1:5403",
            seeds: Cluster::SeedSource.static([node_a.gossip_addr]),
            gossip_interval: 40.milliseconds,
            dead_node_timeout: 5.seconds,
          )
        )

        begin
          discovered = wait_until(3.seconds) do
            ids = node_a.live_peers.map(&.node_id)
            ids.includes?("node-b") && ids.includes?("node-c")
          end
          discovered.should be_true

          schema = make_sample_schema
          coordinator = ClusterQueryCoordinator.new(node_a, leg_timeout: 120.milliseconds)

          # node-b raises immediately; node-c stalls past leg_timeout; local_hot succeeds!
          stream = coordinator.scatter_gather(
            live: false,
            local_cold: nil,
            local_hot: -> do
              LiveStream.spawn do |s|
                s.send(LiveFrame.schema(schema, shape: ResponseShape::Table))
                s.send(LiveFrame.data(make_sample_batch(schema, pool, [42_i64], ["local-healthy"], [0.9])))
                s.send(LiveFrame.complete(QueryStats.new(rows_returned: 1_i64, execution_time_us: 25_i64)))
              end
            end,
            remote_hot: ->(peer : Cluster::PeerInfo) do
              if peer.node_id == "node-b"
                raise IO::Error.new("connection refused")
              else
                # Simulate a stalled remote peer stream that never finishes within leg_timeout
                LiveStream.spawn do |s|
                  sleep 2.seconds
                  s.send(LiveFrame.data(make_sample_batch(schema, pool, [999_i64], ["late"], [9.9]))) unless s.cancelled?
                end
              end
            end,
          )

          frames = stream.collect_frames
          begin
            frames.count(&.kind.schema?).should eq(1)

            data_ids = [] of Int64
            frames.each do |f|
              if f.kind.data?
                col = f.batch.not_nil![0].as(Arrow::Int64Array)
                col.length.times { |i| data_ids << col[i].not_nil! }
              end
            end
            data_ids.should eq([42_i64])

            warnings = frames.select(&.kind.warning?)
            warnings.size.should eq(2)
            warnings.all? { |w| w.metadata.warning_code == "peer_unavailable" }.should be_true
            warnings.any? { |w| w.metadata.warning_message.try(&.includes?("node-b")) }.should be_true
            warnings.any? { |w| w.metadata.warning_message.try(&.includes?("node-c")) }.should be_true

            completes = frames.select(&.kind.complete?)
            completes.size.should eq(1)
            stats = completes[0].metadata.stats.not_nil!
            stats.rows_returned.should eq(1_i64)
            stats.warning_count.should eq(2_i64)
          ensure
            frames.each(&.release)
          end
        ensure
          node_c.shutdown
          node_b.shutdown
          node_a.shutdown
        end
      end
    end

    it "supports live scatter-gather streaming across a 2-node cluster with leak-free early close" do
      with_checked_pool do |pool|
        node_a = Cluster::ClusterMembership.join(
          Cluster::ClusterConfig.new(
            node_id: "live-a",
            cluster_id: "live-flight-streaming",
            gossip_listen_addr: "127.0.0.1:0",
            query_addr: "127.0.0.1:5501",
            gossip_interval: 40.milliseconds,
            dead_node_timeout: 5.seconds,
          )
        )
        node_b = Cluster::ClusterMembership.join(
          Cluster::ClusterConfig.new(
            node_id: "live-b",
            cluster_id: "live-flight-streaming",
            gossip_listen_addr: "127.0.0.1:0",
            query_addr: "127.0.0.1:5502",
            seeds: Cluster::SeedSource.static([node_a.gossip_addr]),
            gossip_interval: 40.milliseconds,
            dead_node_timeout: 5.seconds,
          )
        )

        begin
          discovered = wait_until(3.seconds) { node_a.live_peers.any? { |p| p.node_id == "live-b" } }
          discovered.should be_true

          schema = make_sample_schema
          stop_flag = Atomic(Bool).new(false)
          leg_done = Channel(Nil).new(2)

          coordinator = ClusterQueryCoordinator.new(node_a, leg_timeout: 2.seconds)
          stream = coordinator.scatter_gather(
            live: true,
            local_cold: nil,
            local_hot: -> do
              LiveStream.spawn(capacity: 2) do |s|
                begin
                  s.send(LiveFrame.schema(schema, shape: ResponseShape::Table))
                  i = 0_i64
                  while !stop_flag.get && !s.cancelled?
                    b = make_sample_batch(schema, pool, [i], ["live-a"], [1.0])
                    break unless s.send(LiveFrame.append(b, start_row_id: i))
                    i += 1
                    Fiber.yield
                  end
                ensure
                  leg_done.send(nil)
                end
              end
            end,
            remote_hot: ->(peer : Cluster::PeerInfo) do
              LiveStream.spawn(capacity: 2) do |s|
                begin
                  s.send(LiveFrame.schema(schema, shape: ResponseShape::Table))
                  i = 100_i64
                  while !stop_flag.get && !s.cancelled?
                    b = make_sample_batch(schema, pool, [i], [peer.node_id], [2.0])
                    break unless s.send(LiveFrame.append(b, start_row_id: i))
                    i += 1
                    Fiber.yield
                  end
                ensure
                  leg_done.send(nil)
                end
              end
            end,
          )

          saw_a = false
          saw_b = false
          schema_seen = 0
          begin
            while (frame = stream.next_frame)
              begin
                case frame.kind
                when FrameKind::Schema
                  schema_seen += 1
                when FrameKind::Append
                  svc = frame.batch.not_nil![1].as(Arrow::Utf8ViewArray)[0]
                  saw_a = true if svc == "live-a"
                  saw_b = true if svc == "live-b"
                end
              ensure
                frame.release
              end
              break if saw_a && saw_b
            end
          ensure
            stop_flag.set(true)
            stream.close
            2.times { leg_done.receive }
          end

          schema_seen.should eq(1)
          saw_a.should be_true
          saw_b.should be_true
        ensure
          node_b.shutdown
          node_a.shutdown
        end
      end
    end

    it "uses pooled FlightClientPool connections and propagates tenant_id and auth headers across scatter_gather_flight" do
      with_checked_pool do |pool|
        ctx = Fiber::ExecutionContext::Parallel.new("live-pool-coord", maximum: 2)
        schema = make_sample_schema

        # Remote peer FlightServer checking Bearer token and x-tenant-id header!
        seen_tenants = [] of String
        seen_mutex = Sync::Mutex.new
        peer_session = Session.new(RuntimeEnv.new(memory_pool: pool, execution_context: ctx))
        peer_batch = make_sample_batch(schema, pool, [10_i64, 20_i64], ["peer-svc", "peer-svc"], [5.5, 6.5])
        peer_tbl = peer_session.register_batches("events", schema, [peer_batch])

        peer_service = TestLivePeerFlightService.new(peer_session)
        auth_cb = ->(hdrs : Hash(String, String)) : Arrow::Flight::AuthContext? do
          return nil unless hdrs["authorization"]? == "Bearer cluster-tok"
          if tid = hdrs["x-tenant-id"]?
            seen_mutex.synchronize { seen_tenants << tid }
          end
          Arrow::Flight::AuthContext.new("coordinator", tenant_id: hdrs["x-tenant-id"]?)
        end
        peer_server = Arrow::Flight::FlightServer.new(
          peer_service,
          host: "127.0.0.1",
          port: 0,
          pool: pool,
          exec_ctx: ctx,
          auth_context_handler: auth_cb,
        )
        peer_server.start

        node_a = Cluster::ClusterMembership.join(Cluster::ClusterConfig.new(
          node_id: "coord-a",
          cluster_id: "live-pool-cluster",
          gossip_listen_addr: "127.0.0.1:0",
          query_addr: "127.0.0.1:19999",
          gossip_interval: 20.milliseconds,
          role: Cluster::NodeRole::QueryWorker,
        ))
        node_b = Cluster::ClusterMembership.join(Cluster::ClusterConfig.new(
          node_id: "ingester-b",
          cluster_id: "live-pool-cluster",
          gossip_listen_addr: "127.0.0.1:0",
          query_addr: "127.0.0.1:#{peer_server.port}",
          seeds: Cluster::SeedSource.static([node_a.gossip_addr]),
          gossip_interval: 20.milliseconds,
          role: Cluster::NodeRole::Ingester,
        ))

        begin
          50.times do
            break if node_a.live_peers_with_role(Cluster::NodeRole::Ingester).size == 1
            sleep 10.milliseconds
          end
          node_a.live_peers_with_role(Cluster::NodeRole::Ingester).size.should eq(1)

          coord = ClusterQueryCoordinator.new(
            node_a,
            leg_timeout: 5.seconds,
            tenant_id: "tenant-default",
            auth_token: "cluster-tok",
          )
          begin
            # Run 2 queries over scatter_gather_flight and verify connection pooling + per-query tenant override
            ["tenant-alpha", "tenant-beta"].each do |tid|
              stream = coord.scatter_gather_flight(
                ticket: Arrow::Flight::Ticket.new("sql:SELECT id, service, latency_ms FROM events"),
                live: false,
                pool: pool,
                tenant_id: tid,
                role: Cluster::NodeRole::Ingester,
              )
              frames = stream.collect_frames
              begin
                ids = [] of Int64
                frames.each do |f|
                  if f.kind.data? && (b = f.batch)
                    arr = b[0].as(Arrow::Int64Array)
                    arr.length.times { |i| ids << arr[i].not_nil! }
                  end
                end
                ids.sort!.should eq([10_i64, 20_i64])
                frames.count(&.kind.warning?).should eq(0)
              ensure
                frames.each(&.release)
              end
            end

            # Pooled connection must be checked back in and reused!
            coord.client_pool.idle_count("127.0.0.1", peer_server.port).should eq(1)
            seen_mutex.synchronize { seen_tenants.dup }.should eq(["tenant-alpha", "tenant-beta"])
          ensure
            coord.close
          end
        ensure
          node_b.shutdown
          node_a.shutdown
          peer_server.stop
          peer_tbl.release
        end
      end
    end
  end

  describe "Sequence Cursors, LiveReplayBuffer, & Schema-Once Streaming Framing" do
    it "assigns monotonic seq_id cursors, replays missed frames on reconnect, and signals replay_gap on eviction with zero leaks" do
      with_checked_pool do |pool|
        schema = make_sample_schema
        hub = ResumableLiveHub.new(replay_capacity: 3)
        begin
          # Publish 5 frames into a ring buffer of capacity 3 (frames 1 & 2 evicted and released!)
          seqs = (1_i64..5_i64).map do |i|
            b = make_sample_batch(schema, pool, [i], ["svc-#{i}"], [i.to_f64])
            hub.publish(LiveFrame.append(b, start_row_id: i))
          end
          seqs.should eq([1_u64, 2_u64, 3_u64, 4_u64, 5_u64])
          hub.replay_buffer.size.should eq(3)
          hub.replay_buffer.oldest_seq_id.should eq(3_u64)
          hub.replay_buffer.latest_seq_id.should eq(5_u64)

          # Reconnect with resume_from_seq = 3 -> gets seq 4, 5 without gap + subsequent live frame 6!
          sub = hub.subscribe(resume_from_seq: 3_u64, capacity: 8)
          b6 = make_sample_batch(schema, pool, [6_i64], ["svc-6"], [6.0])
          hub.publish(LiveFrame.append(b6, start_row_id: 6_i64)).should eq(6_u64)

          received_seqs = [] of UInt64
          received_ids = [] of Int64
          begin
            3.times do
              f = sub.next_frame.not_nil!
              begin
                f.kind.should eq(FrameKind::Append)
                received_seqs << f.seq_id.not_nil!
                received_ids << f.batch.not_nil![0].as(Arrow::Int64Array)[0].not_nil!
              ensure
                f.release
              end
            end
          ensure
            sub.close
          end
          received_seqs.should eq([4_u64, 5_u64, 6_u64])
          received_ids.should eq([4_i64, 5_i64, 6_i64])

          # Reconnect with stale cursor resume_from_seq = 1 -> emits replay_gap warning + remaining buffered [4, 5, 6]
          stale_sub = hub.subscribe(resume_from_seq: 1_u64, capacity: 8)
          begin
            w = stale_sub.next_frame.not_nil!
            w.kind.should eq(FrameKind::Warning)
            w.metadata.warning_code.should eq("replay_gap")
            w.release

            f_next = stale_sub.next_frame.not_nil!
            f_next.seq_id.should eq(4_u64)
            f_next.release
          ensure
            stale_sub.close
          end
        ensure
          hub.close
        end
      end
    end

    it "encodes Arrow schema once per stream via LiveStreamEncoder/Decoder and shrinks delta frames for JSON & Bincode" do
      with_checked_pool do |pool|
        schema_v1 = make_sample_schema
        schema_v2 = Arrow::Schema.new([
          Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("service", Arrow::DataType.utf8_view, nullable: true),
          Arrow::Field.new("latency_ms", Arrow::DataType.float64, nullable: false),
          Arrow::Field.new("region", Arrow::DataType.utf8_view, nullable: false),
        ])

        [WireFormat::Json, WireFormat::Bincode].each do |fmt|
          encoder = LiveStreamEncoder.new
          decoder = LiveStreamDecoder.new

          # 1. Schema frame establishes schema on stream
          sf = LiveFrame.schema(schema_v1, shape: ResponseShape::Table, seq_id: 1_u64)
          sf_fd = encoder.encode(sf, pool, wire_format: fmt)
          sf_dec = decoder.decode(Arrow::Flight::FlightData.from_proto(sf_fd.to_proto), pool)
          sf_dec.kind.should eq(FrameKind::Schema)
          sf_dec.seq_id.should eq(1_u64)
          sf_dec.release
          sf.release

          # 2. Delta Append frame reuses cached schema (NO Schema FlatBuffer repeated!)
          b1 = make_sample_batch(schema_v1, pool, [10_i64, 20_i64], ["api", "db"], [1.5, 2.5])
          af1 = LiveFrame.append(b1, start_row_id: 1_i64, seq_id: 2_u64)
          full_fd = af1.to_flight_data(pool, wire_format: fmt)
          delta_fd = encoder.encode(af1, pool, wire_format: fmt)

          # Schema-once frame MUST be strictly smaller than full self-contained frame!
          delta_fd.data_body.size.should be < full_fd.data_body.size

          dec1 = decoder.decode(Arrow::Flight::FlightData.from_proto(delta_fd.to_proto), pool)
          begin
            dec1.kind.should eq(FrameKind::Append)
            dec1.seq_id.should eq(2_u64)
            rb = dec1.batch.not_nil!
            rb.row_count.should eq(2)
            rb[0].as(Arrow::Int64Array).to_a.should eq([10_i64, 20_i64])
            rb[1].as(Arrow::Utf8ViewArray).to_a.should eq(["api", "db"])
          ensure
            dec1.release
            af1.release
          end

          # 3. Schema evolution: sending a batch with schema_v2 automatically re-emits Schema + RecordBatch!
          b2 = Arrow::RecordBatch.new(schema_v2, [
            Arrow::Int64Array.from_values([30_i64], pool: pool).as(Arrow::ColumnArray),
            Arrow::Utf8ViewArray.from_nullable(["edge"], pool: pool).as(Arrow::ColumnArray),
            Arrow::Float64Array.from_values([3.5], pool: pool).as(Arrow::ColumnArray),
            Arrow::Utf8ViewArray.from_values(["us-east"], pool: pool).as(Arrow::ColumnArray),
          ])
          af2 = LiveFrame.replace(b2, seq_id: 3_u64)
          fd2 = encoder.encode(af2, pool, wire_format: fmt)
          dec2 = decoder.decode(Arrow::Flight::FlightData.from_proto(fd2.to_proto), pool)
          begin
            dec2.kind.should eq(FrameKind::Replace)
            rb2 = dec2.batch.not_nil!
            rb2.schema.column_names.should eq(["id", "service", "latency_ms", "region"])
            rb2[3].as(Arrow::Utf8ViewArray)[0].should eq("us-east")
          ensure
            dec2.release
            af2.release
          end
        end
      end
    end
  end

  describe "IncrementalLiveAggregator & Time-Range / Consistent-Hash Hot Pruning" do
    it "seeds once from a pushed-down snapshot and incrementally folds HotOnly delta Append batches into debounced Replace frames in O(Delta) with zero leaks" do
      with_checked_pool do |pool|
        input_schema = Arrow::Schema.new([
          Arrow::Field.new("service", Arrow::DataType.utf8_view, nullable: false),
          Arrow::Field.new("latency_ms", Arrow::DataType.float64, nullable: true),
        ])

        specs = [
          LiveAggSpec.count_all("cnt_all"),
          LiveAggSpec.count("latency_ms", "cnt_lat"),
          LiveAggSpec.sum("latency_ms", "sum_lat"),
          LiveAggSpec.min("latency_ms", "min_lat"),
          LiveAggSpec.max("latency_ms", "max_lat"),
          LiveAggSpec.avg("latency_ms", "avg_lat"),
        ]

        agg = ChangelogLiveAggregator.new(
          input_schema: input_schema,
          group_columns: ["service"],
          agg_specs: specs,
          debounce_interval: 35.milliseconds,
          pool: pool,
        )

        # Single pushed-down snapshot result:
        #   api: 2 rows (latencies 10.0, 20.0) -> cnt_all=2, cnt_lat=2, sum=30.0, min=10.0, max=20.0, avg=15.0
        #   db:  1 row  (latency 50.0)         -> cnt_all=1, cnt_lat=1, sum=50.0, min=50.0, max=50.0, avg=50.0
        snapshot_invocations = Atomic(Int32).new(0)
        snapshot_provider = -> do
          snapshot_invocations.add(1)
          b = Arrow::RecordBatch.new(agg.output_schema, [
            Arrow::Utf8ViewArray.from_values(["api", "db"], pool: pool).as(Arrow::ColumnArray),
            Arrow::Int64Array.from_values([2_i64, 1_i64], pool: pool).as(Arrow::ColumnArray),
            Arrow::Int64Array.from_values([2_i64, 1_i64], pool: pool).as(Arrow::ColumnArray),
            Arrow::Float64Array.from_nullable([30.0, 50.0], pool: pool).as(Arrow::ColumnArray),
            Arrow::Float64Array.from_nullable([10.0, 50.0], pool: pool).as(Arrow::ColumnArray),
            Arrow::Float64Array.from_nullable([20.0, 50.0], pool: pool).as(Arrow::ColumnArray),
            Arrow::Float64Array.from_nullable([15.0, 50.0], pool: pool).as(Arrow::ColumnArray),
          ])
          [b]
        end

        delta_sender, delta_stream = LiveStream.pipe(16)
        out_stream = agg.run(
          delta_stream: delta_stream,
          snapshot_provider: snapshot_provider,
          table: "latency_stats",
          capacity: 16,
        )

        # Push a rapid burst of 5 HotOnly delta Append batches (should coalesce via debounce!)
        spawn do
          begin
            # Delta 1: api=30.0, api=nil (cnt_all+2, cnt_lat+1, sum+30)
            d1 = Arrow::RecordBatch.new(input_schema, [
              Arrow::Utf8ViewArray.from_values(["api", "api"], pool: pool).as(Arrow::ColumnArray),
              Arrow::Float64Array.from_nullable([30.0, nil], pool: pool).as(Arrow::ColumnArray),
            ])
            delta_sender.send(LiveFrame.append(d1, watermark_ns: 1_000_i64))

            # Delta 2..4: rapid burst for api & db
            [5.0, 45.0, 10.0].each_with_index do |lat, idx|
              d = Arrow::RecordBatch.new(input_schema, [
                Arrow::Utf8ViewArray.from_values([idx == 1 ? "db" : "api"], pool: pool).as(Arrow::ColumnArray),
                Arrow::Float64Array.from_nullable([lat], pool: pool).as(Arrow::ColumnArray),
              ])
              delta_sender.send(LiveFrame.append(d, watermark_ns: (2_000 + idx * 100).to_i64))
            end

            # Delta 5: brand new group "edge" with latency 2.5
            d5 = Arrow::RecordBatch.new(input_schema, [
              Arrow::Utf8ViewArray.from_values(["edge"], pool: pool).as(Arrow::ColumnArray),
              Arrow::Float64Array.from_nullable([2.5], pool: pool).as(Arrow::ColumnArray),
            ])
            delta_sender.send(LiveFrame.append(d5, watermark_ns: 3_000_i64))

            sleep 50.milliseconds
            delta_sender.send(LiveFrame.complete(QueryStats.new))
          ensure
            delta_sender.finish
          end
        end

        frames = out_stream.collect_frames
        begin
          # Snapshot query MUST have run exactly ONCE!
          snapshot_invocations.get.should eq(1)
          agg.snapshot_runs.should eq(1_i64)
          agg.delta_batches_folded.should eq(5_i64)
          agg.deltas_folded.should eq(6_i64)

          frames.first.kind.should eq(FrameKind::Schema)
          replaces = frames.select(&.kind.replace?)
          # 1 initial replace + debounced delta replace(s) (< 1 + 5 un-debounced!)
          replaces.size.should be >= 2
          replaces.size.should be <= 3

          final_batch = replaces.last.batch.not_nil!
          by_svc = {} of String => {Int64, Int64, Float64, Float64, Float64, Float64}
          svcs = final_batch["service"].as(Arrow::Utf8ViewArray)
          c_all = final_batch["cnt_all"].as(Arrow::Int64Array)
          c_lat = final_batch["cnt_lat"].as(Arrow::Int64Array)
          s_lat = final_batch["sum_lat"].as(Arrow::Float64Array)
          mn_lat = final_batch["min_lat"].as(Arrow::Float64Array)
          mx_lat = final_batch["max_lat"].as(Arrow::Float64Array)
          av_lat = final_batch["avg_lat"].as(Arrow::Float64Array)

          final_batch.row_count.times do |r|
            by_svc[svcs[r].not_nil!] = {
              c_all[r].not_nil!,
              c_lat[r].not_nil!,
              s_lat[r].not_nil!,
              mn_lat[r].not_nil!,
              mx_lat[r].not_nil!,
              av_lat[r].not_nil!,
            }
          end

          # api: snapshot(10, 20) + deltas(30, nil, 5, 10) -> cnt_all=6, cnt_lat=5, sum=75, min=5, max=30, avg=15
          by_svc["api"].should eq({6_i64, 5_i64, 75.0, 5.0, 30.0, 15.0})
          # db: snapshot(50) + delta(45) -> cnt_all=2, cnt_lat=2, sum=95, min=45, max=50, avg=47.5
          by_svc["db"].should eq({2_i64, 2_i64, 95.0, 45.0, 50.0, 47.5})
          # edge: delta(2.5) -> cnt_all=1, cnt_lat=1, sum=2.5, min=2.5, max=2.5, avg=2.5
          by_svc["edge"].should eq({1_i64, 1_i64, 2.5, 2.5, 2.5, 2.5})
        ensure
          frames.each(&.release)
        end
      end
    end

    it "prunes ALL hot ingester fan-out legs for historical queries and routes only to consistent-hash target_peers" do
      with_checked_pool do |pool|
        schema = make_sample_schema
        m_coord = Cluster::ClusterMembership.join(Cluster::ClusterConfig.new(
          node_id: "coord-prune",
          cluster_id: "prune-route-cluster",
          gossip_listen_addr: "127.0.0.1:0",
          query_addr: "127.0.0.1:21000",
          gossip_interval: 20.milliseconds,
          role: Cluster::NodeRole::QueryWorker,
        ))
        ingesters = (1..4).map do |i|
          Cluster::ClusterMembership.join(Cluster::ClusterConfig.new(
            node_id: "ing-#{i}",
            cluster_id: "prune-route-cluster",
            gossip_listen_addr: "127.0.0.1:0",
            query_addr: "127.0.0.1:#{21000 + i}",
            seeds: Cluster::SeedSource.static([m_coord.gossip_addr]),
            gossip_interval: 20.milliseconds,
            role: Cluster::NodeRole::Ingester,
          ))
        end

        begin
          80.times do
            break if m_coord.ingester_peers.size == 4
            sleep 10.milliseconds
          end
          m_coord.ingester_peers.size.should eq(4)

          coordinator = ClusterQueryCoordinator.new(m_coord, leg_timeout: 5.seconds)
          begin
            now_ns = Time.utc.to_unix_ns.to_i64
            hot_retention_ns = 1.hour.total_nanoseconds.to_i64

            # 1. Historical query (query_max_time_ns strictly older than now - hot_retention_ns):
            #    MUST skip local_hot AND ALL 4 remote hot ingesters (0 hot calls!), running ONLY local_cold!
            cold_calls = Atomic(Int32).new(0)
            local_hot_calls = Atomic(Int32).new(0)
            remote_hot_calls = Atomic(Int32).new(0)

            hist_stream = coordinator.scatter_gather(
              live: false,
              local_cold: -> do
                cold_calls.add(1)
                b = make_sample_batch(schema, pool, [999_i64], ["cold"], [1.0])
                LiveStream.from_frames([
                  LiveFrame.schema(schema),
                  LiveFrame.data(b),
                  LiveFrame.complete(QueryStats.new(rows_returned: 1_i64)),
                ])
              end,
              local_hot: -> do
                local_hot_calls.add(1)
                LiveStream.from_frames([LiveFrame.complete(QueryStats.new)])
              end,
              remote_hot: ->(_peer : Cluster::PeerInfo) do
                remote_hot_calls.add(1)
                LiveStream.from_frames([LiveFrame.complete(QueryStats.new)])
              end,
              role: Cluster::NodeRole::Ingester,
              query_max_time_ns: now_ns - 2.hours.total_nanoseconds.to_i64,
              hot_retention_ns: hot_retention_ns,
            )

            hist_frames = hist_stream.collect_frames
            begin
              cold_calls.get.should eq(1)
              local_hot_calls.get.should eq(0)
              remote_hot_calls.get.should eq(0)
              data_frames = hist_frames.select(&.kind.data?)
              data_frames.size.should eq(1)
              data_frames[0].batch.not_nil![0].as(Arrow::Int64Array)[0].should eq(999_i64)
            ensure
              hist_frames.each(&.release)
            end

            # 2. Consistent-hash target_peers routing (RF=2 out of 4 ingesters):
            #    Fans out ONLY to the 2 routed ingesters instead of all 4!
            routed_peers = m_coord.route_ingesters("acme", "traces", "service=checkout", replicas: 2)
            routed_peers.size.should eq(2)
            routed_ids = routed_peers.map(&.node_id).sort!

            contacted_mutex = Mutex.new
            contacted_peers = [] of String
            local_hot_calls.set(0)

            routed_stream = coordinator.scatter_gather(
              live: false,
              local_cold: nil,
              local_hot: -> do
                local_hot_calls.add(1)
                LiveStream.from_frames([LiveFrame.complete(QueryStats.new)])
              end,
              remote_hot: ->(peer : Cluster::PeerInfo) do
                contacted_mutex.synchronize { contacted_peers << peer.node_id }
                b = make_sample_batch(schema, pool, [1_i64], [peer.node_id], [2.0])
                LiveStream.from_frames([
                  LiveFrame.schema(schema),
                  LiveFrame.data(b),
                  LiveFrame.complete(QueryStats.new(rows_returned: 1_i64)),
                ])
              end,
              query_max_time_ns: now_ns,
              hot_retention_ns: hot_retention_ns,
              target_peers: routed_peers,
            )

            routed_frames = routed_stream.collect_frames
            begin
              local_hot_calls.get.should eq(0) # coord-prune is a QueryWorker, not in target_peers
              contacted_peers.sort!.should eq(routed_ids)
              contacted_peers.size.should eq(2) # NOT 4!
            ensure
              routed_frames.each(&.release)
            end
          ensure
            coordinator.close
          end
        ensure
          ingesters.each(&.shutdown)
          m_coord.shutdown
        end
      end
    end
  end

  describe "Hardening & Streaming Parity" do
    it "ResumableLiveHub#publish never blocks on a slow subscriber and flags Warning('slow_consumer') with zero leaks" do
      with_checked_pool do |pool|
        schema = make_sample_schema
        hub = ResumableLiveHub.new(replay_capacity: 64)

        slow_sub = hub.subscribe(capacity: 2)
        fast_sub = hub.subscribe(capacity: 16)

        fast_received = [] of UInt64
        fast_done = Channel(Nil).new(1)
        spawn do
          begin
            10.times do
              if f = fast_sub.next_frame
                fast_received << f.seq_id.not_nil!
                f.release
              end
            end
          ensure
            fast_done.send(nil)
          end
        end

        begin
          start = Time.instant
          10.times do |i|
            b = make_sample_batch(schema, pool, [i.to_i64], ["svc"], [i.to_f64])
            hub.publish(LiveFrame.append(b, start_row_id: i.to_i64))
          end
          elapsed = Time.instant - start
          # Publishing MUST complete immediately without blocking on slow_sub's full capacity=2 channel
          elapsed.should be < 200.milliseconds

          fast_done.receive
          fast_received.should eq((1_u64..10_u64).to_a)
          hub.dropped_frames.should be >= 8_u64

          # When slow_sub resumes reading, it MUST receive Warning("slow_consumer")
          first = slow_sub.next_frame.not_nil!
          begin
            first.kind.should eq(FrameKind::Warning)
            first.metadata.warning_code.should eq("slow_consumer")
          ensure
            first.release
          end
        ensure
          slow_sub.close
          fast_sub.close
          hub.close
        end
      end
    end

    it "StreamMultiplexer.merge_legs aligns global watermark to min(active_leg_watermarks) and preserves rows_scanned / bytes_read" do
      with_checked_pool do |pool|
        # 1. Watermark alignment across 2 live legs
        s1, leg1 = LiveStream.pipe(8)
        s2, leg2 = LiveStream.pipe(8)
        merged = StreamMultiplexer.merge_legs([leg1, leg2], live: true, capacity: 16)

        begin
          # Leg 2 reports 5000 while leg 1 has not reported yet -> global watermark must NOT emit 5000
          s2.send(LiveFrame.heartbeat(5_000_i64))
          merged.next_frame_with_timeout(25.milliseconds).should eq(:timeout)

          # Leg 1 reports 1000 -> global watermark emits min(1000, 5000) = 1000
          s1.send(LiveFrame.heartbeat(1_000_i64))
          f1 = merged.next_frame_with_timeout(500.milliseconds).as(LiveFrame)
          begin
            f1.kind.should eq(FrameKind::Heartbeat)
            f1.metadata.watermark_ns.should eq(1_000_i64)
          ensure
            f1.release
          end

          # Leg 2 jumps to 8000 while leg 1 is still at 1000 -> aligned watermark stays at 1000
          s2.send(LiveFrame.heartbeat(8_000_i64))
          f2 = merged.next_frame_with_timeout(500.milliseconds).as(LiveFrame)
          begin
            f2.kind.should eq(FrameKind::Heartbeat)
            f2.metadata.watermark_ns.should eq(1_000_i64)
          ensure
            f2.release
          end

          # Leg 1 advances to 3000 -> aligned watermark advances to 3000
          s1.send(LiveFrame.heartbeat(3_000_i64))
          f3 = merged.next_frame_with_timeout(500.milliseconds).as(LiveFrame)
          begin
            f3.kind.should eq(FrameKind::Heartbeat)
            f3.metadata.watermark_ns.should eq(3_000_i64)
          ensure
            f3.release
          end

          # Leg 1 closes -> only leg 2 remains active at 8000 -> global watermark advances to 8000
          s1.finish
          f4 = merged.next_frame_with_timeout(500.milliseconds).as(LiveFrame)
          begin
            f4.kind.should eq(FrameKind::Heartbeat)
            f4.metadata.watermark_ns.should eq(8_000_i64)
          ensure
            f4.release
          end
        ensure
          s1.finish
          s2.finish
          merged.close
        end

        # 2. QueryStats rows_scanned & bytes_read preservation in bounded merge
        b_leg1 = LiveStream.from_frames([
          LiveFrame.complete(QueryStats.new(rows_returned: 10_i64, execution_time_us: 100_i64, warning_count: 1_i64, rows_scanned: 500_i64, bytes_read: 4096_i64)),
        ])
        b_leg2 = LiveStream.from_frames([
          LiveFrame.complete(QueryStats.new(rows_returned: 20_i64, execution_time_us: 250_i64, warning_count: 2_i64, rows_scanned: 1500_i64, bytes_read: 8192_i64)),
        ])
        bm = StreamMultiplexer.merge_legs([b_leg1, b_leg2], live: false)
        frames = bm.collect_frames
        begin
          frames.size.should eq(1)
          st = frames[0].metadata.stats.not_nil!
          st.rows_returned.should eq(30_i64)
          st.execution_time_us.should eq(250_i64)
          st.warning_count.should eq(3_i64)
          st.rows_scanned.should eq(2000_i64)
          st.bytes_read.should eq(12288_i64)
        ensure
          frames.each(&.release)
        end
      end
    end

    it "LiveReplayBuffer handles UInt64::MAX without overflow and resends cached Schema on replay_gap" do
      with_checked_pool do |pool|
        schema = make_sample_schema
        buf = LiveReplayBuffer.new(capacity: 3)

        begin
          # seq 1 = Schema (will be evicted once 4 more frames are appended!)
          sf = LiveFrame.schema(schema, shape: ResponseShape::Table, table: "events")
          buf.append(sf).should eq(1_u64)
          sf.release

          # seq 2..5 = Append frames -> ring retains [3, 4, 5], evicting seq 1 (Schema) and seq 2
          (2..5).each do |i|
            b = make_sample_batch(schema, pool, [i.to_i64], ["svc"], [i.to_f64])
            af = LiveFrame.append(b, table: "events")
            buf.append(af).should eq(i.to_u64)
            af.release
          end

          # UInt64::MAX must NOT overflow!
          empty_frames, max_gap = buf.replay_from(UInt64::MAX)
          empty_frames.should be_empty
          max_gap.should be_false

          # Resuming from seq 1 triggers replay_gap AND must resend cached latest Schema before post-gap frames!
          rs = buf.replay_stream(resume_from_seq: 1_u64)
          frames = rs.collect_frames
          begin
            frames.size.should eq(5) # Warning(replay_gap) + Schema + 3 Append frames (seq 3, 4, 5)
            frames[0].kind.should eq(FrameKind::Warning)
            frames[0].metadata.warning_code.should eq("replay_gap")
            frames[1].kind.should eq(FrameKind::Schema)
            frames[1].table.should eq("events")
            frames[1].schema.not_nil!.column_names.should eq(["id", "service", "latency_ms"])
            frames[2..4].map(&.seq_id).should eq([3_u64, 4_u64, 5_u64])
          ensure
            frames.each(&.release)
          end
        ensure
          buf.close
        end
      end
    end

    it "BincodeCodec preserves seq_id, exact int/float widths, and Timestamp/Duration units & timezones" do
      cols = [
        ColumnDef.new("c_i8", "Int8", "field"),
        ColumnDef.new("c_i16", "Int16", "field"),
        ColumnDef.new("c_i32", "Int32", "field"),
        ColumnDef.new("c_u8", "UInt8", "field"),
        ColumnDef.new("c_u16", "UInt16", "field"),
        ColumnDef.new("c_u32", "UInt32", "field"),
        ColumnDef.new("c_f32", "Float32", "field"),
        ColumnDef.new("c_d32", "Date32", "field"),
        ColumnDef.new("c_bin", "BinaryView", "field"),
        ColumnDef.new("c_ts_ms", "Timestamp(Millisecond, \"UTC\")", "navigation"),
        ColumnDef.new("c_dur_us", "Duration(Microsecond)", "trace_group"),
      ]
      meta = FrameMetadata.new(
        kind: FrameKind::Schema,
        shape: ResponseShape::TimeSeries,
        columns: cols,
        watermark_ns: 999_i64,
        seq_id: 42_u64,
      )
      encoded = BincodeCodec.encode(meta)
      decoded = BincodeCodec.decode(encoded)
      decoded.seq_id.should eq(42_u64)
      decoded.watermark_ns.should eq(999_i64)
      decoded.columns.not_nil!.should eq(cols)

      # seq_id preserved on non-Schema frames too (Append, Heartbeat, Warning, Complete)
      [
        FrameMetadata.new(kind: FrameKind::Append, start_row_id: 5_i64, seq_id: 101_u64),
        FrameMetadata.new(kind: FrameKind::Heartbeat, watermark_ns: 777_i64, seq_id: 102_u64),
        FrameMetadata.new(kind: FrameKind::Warning, warning_code: "slow_consumer", warning_message: "lagged", seq_id: 103_u64),
        FrameMetadata.new(kind: FrameKind::Warning, warning_code: "replay_gap", warning_message: "evicted", seq_id: 104_u64),
        FrameMetadata.new(kind: FrameKind::Complete, stats: QueryStats.new(rows_returned: 3_i64), seq_id: 105_u64),
      ].each do |m|
        dec = BincodeCodec.decode(BincodeCodec.encode(m))
        dec.kind.should eq(m.kind)
        dec.seq_id.should eq(m.seq_id)
        dec.warning_code.should eq(m.warning_code) if m.warning_code
      end
    end

    it "IncrementalLiveAggregator handles Int8/16/UInt8/16/UInt64, NaN keys, Expire/Update retractions, max_groups, and strict AVG count seeding" do
      with_checked_pool do |pool|
        # 1. Int8/Int16/UInt8/UInt16/UInt64 keys & large UInt64 values (> Int64::MAX)
        wide_schema = Arrow::Schema.new([
          Arrow::Field.new("k_i8", Arrow::DataType.int8, nullable: false),
          Arrow::Field.new("k_i16", Arrow::DataType.int16, nullable: false),
          Arrow::Field.new("k_u8", Arrow::DataType.uint8, nullable: false),
          Arrow::Field.new("k_u16", Arrow::DataType.uint16, nullable: false),
          Arrow::Field.new("v_u64", Arrow::DataType.uint64, nullable: false),
        ])
        big1 = 10_000_000_000_000_000_000_u64 # > Int64::MAX
        big2 = 5_000_000_000_000_000_000_u64  # sum = 15e18 (> Int64::MAX, < UInt64::MAX)
        wide_agg = IncrementalLiveAggregator.new(
          input_schema: wide_schema,
          group_columns: ["k_i8", "k_i16", "k_u8", "k_u16"],
          agg_specs: [
            LiveAggSpec.sum("v_u64", "sum_u64"),
            LiveAggSpec.min("v_u64", "min_u64"),
            LiveAggSpec.max("v_u64", "max_u64"),
          ],
          pool: pool,
        )
        wb = Arrow::RecordBatch.new(wide_schema, [
          Arrow::Int8Array.from_values([-5_i8, -5_i8], pool: pool).as(Arrow::ColumnArray),
          Arrow::Int16Array.from_values([300_i16, 300_i16], pool: pool).as(Arrow::ColumnArray),
          Arrow::UInt8Array.from_values([200_u8, 200_u8], pool: pool).as(Arrow::ColumnArray),
          Arrow::UInt16Array.from_values([60000_u16, 60000_u16], pool: pool).as(Arrow::ColumnArray),
          Arrow::UInt64Array.from_values([big1, big2], pool: pool).as(Arrow::ColumnArray),
        ])
        begin
          wide_agg.fold_batch(wb)
        ensure
          wb.release
        end
        ws = wide_agg.snapshot_batch(pool)
        begin
          ws.row_count.should eq(1)
          ws[0].as(Arrow::Int8Array)[0].should eq(-5_i8)
          ws[1].as(Arrow::Int16Array)[0].should eq(300_i16)
          ws[2].as(Arrow::UInt8Array)[0].should eq(200_u8)
          ws[3].as(Arrow::UInt16Array)[0].should eq(60000_u16)
          ws[4].as(Arrow::UInt64Array)[0].should eq(big1 + big2)
          ws[5].as(Arrow::UInt64Array)[0].should eq(big2)
          ws[6].as(Arrow::UInt64Array)[0].should eq(big1)
        ensure
          ws.release
        end

        # 2. NaN and -0.0/+0.0 group key canonicalization
        nan_schema = Arrow::Schema.new([
          Arrow::Field.new("k_f64", Arrow::DataType.float64, nullable: false),
          Arrow::Field.new("v", Arrow::DataType.int64, nullable: false),
        ])
        nan_agg = IncrementalLiveAggregator.new(
          input_schema: nan_schema,
          group_columns: ["k_f64"],
          agg_specs: [LiveAggSpec.count_all("cnt"), LiveAggSpec.sum("v", "sum_v")],
          pool: pool,
        )
        nb = Arrow::RecordBatch.new(nan_schema, [
          Arrow::Float64Array.from_values([Float64::NAN, Float64::NAN, -0.0, 0.0], pool: pool).as(Arrow::ColumnArray),
          Arrow::Int64Array.from_values([10_i64, 20_i64, 3_i64, 7_i64], pool: pool).as(Arrow::ColumnArray),
        ])
        begin
          nan_agg.fold_batch(nb)
        ensure
          nb.release
        end
        nan_agg.group_count.should eq(2) # {NaN} and {0.0}
        ns = nan_agg.snapshot_batch(pool)
        begin
          ns.row_count.should eq(2)
          nan_idx = ns[0].as(Arrow::Float64Array)[0].not_nil!.nan? ? 0 : 1
          zero_idx = 1 - nan_idx
          ns[1].as(Arrow::Int64Array)[nan_idx].should eq(2_i64)
          ns[2].as(Arrow::Int64Array)[nan_idx].should eq(30_i64)
          ns[1].as(Arrow::Int64Array)[zero_idx].should eq(2_i64)
          ns[2].as(Arrow::Int64Array)[zero_idx].should eq(10_i64)
        ensure
          ns.release
        end

        # 3. Expire & Update retractions (including cross-group update, exact MIN/MAX recompute, and empty group removal)
        ret_schema = Arrow::Schema.new([
          Arrow::Field.new("svc", Arrow::DataType.utf8_view, nullable: false),
          Arrow::Field.new("lat", Arrow::DataType.float64, nullable: true),
        ])
        ret_agg = IncrementalLiveAggregator.new(
          input_schema: ret_schema,
          group_columns: ["svc"],
          agg_specs: [
            LiveAggSpec.count_all("cnt"),
            LiveAggSpec.sum("lat", "sum_lat"),
            LiveAggSpec.min("lat", "min_lat"),
            LiveAggSpec.max("lat", "max_lat"),
            LiveAggSpec.avg("lat", "avg_lat"),
          ],
          debounce_interval: 10.milliseconds,
          pool: pool,
        )
        dsender, dstream = LiveStream.pipe(16)
        out = ret_agg.run(delta_stream: dstream, capacity: 16)
        spawn do
          begin
            # Append row_id 1: (api, 10.0), row_id 2: (api, 50.0), row_id 3: (db, 100.0)
            b1 = Arrow::RecordBatch.new(ret_schema, [
              Arrow::Utf8ViewArray.from_values(["api", "api", "db"], pool: pool).as(Arrow::ColumnArray),
              Arrow::Float64Array.from_nullable([10.0, 50.0, 100.0], pool: pool).as(Arrow::ColumnArray),
            ])
            dsender.send(LiveFrame.append(b1, start_row_id: 1_i64))

            # Update row_id 2: (api, 50.0) -> (api, 20.0) => api now has [10.0, 20.0] (max drops 50 -> 20!)
            bu = Arrow::RecordBatch.new(ret_schema, [
              Arrow::Utf8ViewArray.from_values(["api"], pool: pool).as(Arrow::ColumnArray),
              Arrow::Float64Array.from_nullable([20.0], pool: pool).as(Arrow::ColumnArray),
            ])
            dsender.send(LiveFrame.update(bu, row_id: 2_i64))

            # Expire row_id 1: (api, 10.0) => api now has [20.0] (min rises 10 -> 20!)
            dsender.send(LiveFrame.expire(row_id: 1_i64))

            # Expire row_id 3: (db, 100.0) => db group becomes empty and is removed!
            dsender.send(LiveFrame.expire(row_id: 3_i64))

            dsender.send(LiveFrame.complete(QueryStats.new))
          ensure
            dsender.finish
          end
        end
        rframes = out.collect_frames
        begin
          last_rep = rframes.select(&.kind.replace?).last.batch.not_nil!
          last_rep.row_count.should eq(1)
          last_rep[0].as(Arrow::Utf8ViewArray)[0].should eq("api")
          last_rep[1].as(Arrow::Int64Array)[0].should eq(1_i64)
          last_rep[2].as(Arrow::Float64Array)[0].not_nil!.should be_close(20.0, 1e-6)
          last_rep[3].as(Arrow::Float64Array)[0].not_nil!.should be_close(20.0, 1e-6)
          last_rep[4].as(Arrow::Float64Array)[0].not_nil!.should be_close(20.0, 1e-6)
          last_rep[5].as(Arrow::Float64Array)[0].not_nil!.should be_close(20.0, 1e-6)
        ensure
          rframes.each(&.release)
        end

        # 4. max_groups eviction cap
        cap_agg = IncrementalLiveAggregator.new(
          input_schema: ret_schema,
          group_columns: ["svc"],
          agg_specs: [LiveAggSpec.count_all("cnt")],
          pool: pool,
          max_groups: 2,
        )
        cb = Arrow::RecordBatch.new(ret_schema, [
          Arrow::Utf8ViewArray.from_values(["g1", "g2", "g3", "g4"], pool: pool).as(Arrow::ColumnArray),
          Arrow::Float64Array.from_nullable([1.0, 2.0, 3.0, 4.0], pool: pool).as(Arrow::ColumnArray),
        ])
        begin
          cap_agg.fold_batch(cb)
        ensure
          cb.release
        end
        cap_agg.group_count.should eq(2)
        cap_agg.groups_evicted.should eq(2_i64)

        # 5. AVG seeding via seed_from_snapshot MUST raise ArgumentError when no count column is available
        avg_only_agg = IncrementalLiveAggregator.new(
          input_schema: ret_schema,
          group_columns: ["svc"],
          agg_specs: [LiveAggSpec.avg("lat", "avg_lat")],
          pool: pool,
        )
        bad_snap = Arrow::RecordBatch.new(avg_only_agg.output_schema, [
          Arrow::Utf8ViewArray.from_values(["api"], pool: pool).as(Arrow::ColumnArray),
          Arrow::Float64Array.from_nullable([15.0], pool: pool).as(Arrow::ColumnArray),
        ])
        begin
          expect_raises(ArgumentError, /requires a count column/) do
            avg_only_agg.seed_from_snapshot([bad_snap])
          end
        ensure
          bad_snap.release
        end
      end
    end

    it "ClusterQueryCoordinator enforces live_idle_timeout on silently dead remote live peers" do
      with_checked_pool do |pool|
        schema = make_sample_schema
        m_a = Cluster::ClusterMembership.join(
          Cluster::ClusterConfig.new(
            node_id: "live-idle-coord",
            cluster_id: "live-idle-test",
            gossip_listen_addr: "127.0.0.1:0",
            query_addr: "127.0.0.1:19401",
            gossip_interval: 40.milliseconds,
            dead_node_timeout: 5.seconds,
          )
        )
        m_dead = Cluster::ClusterMembership.join(
          Cluster::ClusterConfig.new(
            node_id: "live-dead-peer",
            cluster_id: "live-idle-test",
            gossip_listen_addr: "127.0.0.1:0",
            query_addr: "127.0.0.1:19402",
            seeds: Cluster::SeedSource.static([m_a.gossip_addr]),
            gossip_interval: 40.milliseconds,
            dead_node_timeout: 5.seconds,
          )
        )

        begin
          wait_until(3.seconds) { m_a.live_peers.any? { |p| p.node_id == "live-dead-peer" } }.should be_true

          coordinator = ClusterQueryCoordinator.new(
            m_a,
            leg_timeout: 2.seconds,
            live_idle_timeout: 60.milliseconds,
          )
          dead_sender, dead_stream = LiveStream.pipe(8)
          local_sender, local_stream = LiveStream.pipe(8)

          begin
            merged = coordinator.scatter_gather(
              live: true,
              local_cold: nil,
              local_hot: -> { local_stream },
              remote_hot: ->(_peer : Cluster::PeerInfo) {
                # Emits initial Schema then hangs silently forever (no heartbeats, no close)
                dead_sender.send(LiveFrame.schema(schema))
                dead_stream
              },
            )

            begin
              # Local leg emits a heartbeat so merged stays healthy
              local_sender.send(LiveFrame.schema(schema))

              got_idle_warning = false
              deadline = Time.instant + 1.second
              while Time.instant < deadline
                res = merged.next_frame_with_timeout(200.milliseconds)
                case res
                when LiveFrame
                  begin
                    if res.kind.warning? && res.metadata.warning_code == "peer_unavailable" &&
                       (res.metadata.warning_message || "").includes?("idle timeout")
                      got_idle_warning = true
                      break
                    end
                  ensure
                    res.release
                  end
                when nil
                  break
                end
              end

              got_idle_warning.should be_true
            ensure
              merged.close
            end
          ensure
            dead_sender.finish
            local_sender.finish
            coordinator.close
          end
        ensure
          m_dead.shutdown
          m_a.shutdown
        end
      end
    end
  end
end
