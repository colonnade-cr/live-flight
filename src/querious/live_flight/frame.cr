require "json"
require "arrow-flight"
require "arrow-ipc"

module Querious
  module LiveFlight
    # Logical presentation shape for a reactive query response.
    enum ResponseShape
      Table
      TimeSeries
      Heatmap
      TraceTimeline
      TraceTree
      PatternGroups
      Scalar
    end

    # Wire-level frame discriminator carried in `FlightData#app_metadata`.
    enum FrameKind
      Schema
      Data
      Append
      Update
      Expire
      Replace
      Heartbeat
      Warning
      Complete
    end

    # Column presentation descriptor embedded in `Schema` frame metadata.
    struct ColumnDef
      include JSON::Serializable

      getter name : String
      getter data_type : String
      getter role : String = "data"

      def initialize(
        @name : String,
        @data_type : String,
        @role : String = "data",
      )
      end

      def self.from_schema(schema : Arrow::Schema, role : String = "data") : Array(ColumnDef)
        schema.fields.map do |field|
          new(field.name, field.data_type.to_s, role)
        end
      end
    end

    # Execution summary statistics carried in `Complete` frame metadata.
    struct QueryStats
      include JSON::Serializable

      getter rows_returned : Int64 = 0_i64
      getter execution_time_us : Int64 = 0_i64
      getter warning_count : Int64 = 0_i64
      getter rows_scanned : Int64 = 0_i64
      getter bytes_read : Int64 = 0_i64

      def initialize(
        @rows_returned : Int64 = 0_i64,
        @execution_time_us : Int64 = 0_i64,
        @warning_count : Int64 = 0_i64,
        @rows_scanned : Int64 = 0_i64,
        @bytes_read : Int64 = 0_i64,
      )
      end
    end

    # JSON-serializable frame envelope stored in `Arrow::Flight::FlightData#app_metadata`.
    struct FrameMetadata
      include JSON::Serializable

      getter kind : FrameKind
      @[JSON::Field(emit_null: false)]
      getter table : String? = nil
      @[JSON::Field(emit_null: false)]
      getter shape : ResponseShape? = nil
      @[JSON::Field(emit_null: false)]
      getter columns : Array(ColumnDef)? = nil
      @[JSON::Field(emit_null: false)]
      getter watermark_ns : Int64? = nil
      @[JSON::Field(emit_null: false)]
      getter start_row_id : Int64? = nil
      @[JSON::Field(emit_null: false)]
      getter row_id : Int64? = nil
      @[JSON::Field(emit_null: false)]
      getter warning_code : String? = nil
      @[JSON::Field(emit_null: false)]
      getter warning_message : String? = nil
      @[JSON::Field(emit_null: false)]
      getter stats : QueryStats? = nil
      @[JSON::Field(emit_null: false)]
      getter seq_id : UInt64? = nil

      def initialize(
        @kind : FrameKind,
        @table : String? = nil,
        @shape : ResponseShape? = nil,
        @columns : Array(ColumnDef)? = nil,
        @watermark_ns : Int64? = nil,
        @start_row_id : Int64? = nil,
        @row_id : Int64? = nil,
        @warning_code : String? = nil,
        @warning_message : String? = nil,
        @stats : QueryStats? = nil,
        @seq_id : UInt64? = nil,
      )
      end

      def with_seq_id(seq_id : UInt64) : FrameMetadata
        FrameMetadata.new(
          kind: @kind,
          table: @table,
          shape: @shape,
          columns: @columns,
          watermark_ns: @watermark_ns,
          start_row_id: @start_row_id,
          row_id: @row_id,
          warning_code: @warning_code,
          warning_message: @warning_message,
          stats: @stats,
          seq_id: seq_id,
        )
      end

      def to_json_bytes : Bytes
        to_json.to_slice
      end

      def self.from_json_bytes(bytes : Bytes) : FrameMetadata
        from_json(String.new(bytes))
      end
    end

    # Reactive streaming frame combining JSON `FrameMetadata` with optional
    # Apache Arrow `Schema` and off-GC `RecordBatch` payloads.
    #
    # Ownership:
    # A `LiveFrame` owns its optional `@batch`. Call `#release` deterministically
    # when done consuming a frame; `#release` is thread-safe and idempotent.
    #
    # ```
    # frame = Querious::LiveFlight::LiveFrame.heartbeat(Time.utc.to_unix_ns.to_i64)
    # flight_data = frame.to_flight_data
    # decoded = Querious::LiveFlight::LiveFrame.from_flight_data(flight_data)
    # decoded.release
    # frame.release
    # ```
    class LiveFrame
      getter metadata : FrameMetadata
      getter schema : Arrow::Schema?
      getter batch : Arrow::RecordBatch?

      @released = Atomic(Bool).new(false)

      def initialize(
        @metadata : FrameMetadata,
        @schema : Arrow::Schema? = nil,
        @batch : Arrow::RecordBatch? = nil,
      )
      end

      def kind : FrameKind
        @metadata.kind
      end

      def table : String?
        @metadata.table
      end

      def seq_id : UInt64?
        @metadata.seq_id
      end

      # Assigns a monotonic sequence cursor in-place on this frame's metadata.
      def assign_seq_id(seq_id : UInt64) : self
        @metadata = @metadata.with_seq_id(seq_id)
        self
      end

      # Returns a new retained `LiveFrame` carrying `seq_id`.
      def with_seq_id(seq_id : UInt64) : LiveFrame
        raise Error.new("Cannot copy a released LiveFrame") if @released.get
        LiveFrame.new(@metadata.with_seq_id(seq_id), @schema, @batch.try(&.retain))
      end

      def released? : Bool
        @released.get
      end

      # Convenience constructors for each `FrameKind`.
      def self.schema(
        schema : Arrow::Schema,
        shape : ResponseShape = ResponseShape::Table,
        table : String? = nil,
        columns : Array(ColumnDef)? = nil,
        watermark_ns : Int64? = nil,
        seq_id : UInt64? = nil,
      ) : LiveFrame
        meta = FrameMetadata.new(
          kind: FrameKind::Schema,
          table: table,
          shape: shape,
          columns: columns,
          watermark_ns: watermark_ns,
          seq_id: seq_id,
        )
        new(meta, schema: schema)
      end

      def self.data(
        batch : Arrow::RecordBatch,
        table : String? = nil,
        start_row_id : Int64? = nil,
        watermark_ns : Int64? = nil,
        seq_id : UInt64? = nil,
      ) : LiveFrame
        meta = FrameMetadata.new(
          kind: FrameKind::Data,
          table: table,
          start_row_id: start_row_id,
          watermark_ns: watermark_ns,
          seq_id: seq_id,
        )
        new(meta, schema: batch.schema, batch: batch)
      end

      def self.append(
        batch : Arrow::RecordBatch,
        table : String? = nil,
        start_row_id : Int64? = nil,
        watermark_ns : Int64? = nil,
        seq_id : UInt64? = nil,
      ) : LiveFrame
        meta = FrameMetadata.new(
          kind: FrameKind::Append,
          table: table,
          start_row_id: start_row_id,
          watermark_ns: watermark_ns,
          seq_id: seq_id,
        )
        new(meta, schema: batch.schema, batch: batch)
      end

      def self.update(
        batch : Arrow::RecordBatch,
        row_id : Int64? = nil,
        table : String? = nil,
        watermark_ns : Int64? = nil,
        seq_id : UInt64? = nil,
      ) : LiveFrame
        meta = FrameMetadata.new(
          kind: FrameKind::Update,
          table: table,
          row_id: row_id,
          watermark_ns: watermark_ns,
          seq_id: seq_id,
        )
        new(meta, schema: batch.schema, batch: batch)
      end

      def self.expire(
        row_id : Int64,
        table : String? = nil,
        watermark_ns : Int64? = nil,
        seq_id : UInt64? = nil,
      ) : LiveFrame
        meta = FrameMetadata.new(
          kind: FrameKind::Expire,
          table: table,
          row_id: row_id,
          watermark_ns: watermark_ns,
          seq_id: seq_id,
        )
        new(meta)
      end

      def self.replace(
        batch : Arrow::RecordBatch,
        table : String? = nil,
        watermark_ns : Int64? = nil,
        seq_id : UInt64? = nil,
      ) : LiveFrame
        meta = FrameMetadata.new(
          kind: FrameKind::Replace,
          table: table,
          watermark_ns: watermark_ns,
          seq_id: seq_id,
        )
        new(meta, schema: batch.schema, batch: batch)
      end

      def self.heartbeat(
        watermark_ns : Int64,
        table : String? = nil,
        seq_id : UInt64? = nil,
      ) : LiveFrame
        meta = FrameMetadata.new(
          kind: FrameKind::Heartbeat,
          table: table,
          watermark_ns: watermark_ns,
          seq_id: seq_id,
        )
        new(meta)
      end

      def self.warning(
        code : String,
        message : String,
        table : String? = nil,
        seq_id : UInt64? = nil,
      ) : LiveFrame
        meta = FrameMetadata.new(
          kind: FrameKind::Warning,
          table: table,
          warning_code: code,
          warning_message: message,
          seq_id: seq_id,
        )
        new(meta)
      end

      def self.complete(
        stats : QueryStats = QueryStats.new,
        table : String? = nil,
        seq_id : UInt64? = nil,
      ) : LiveFrame
        meta = FrameMetadata.new(
          kind: FrameKind::Complete,
          table: table,
          stats: stats,
          seq_id: seq_id,
        )
        new(meta)
      end

      # Deterministically releases any owned off-GC `RecordBatch`. Idempotent.
      def release : Nil
        return if @released.swap(true)
        @batch.try(&.release)
      end

      # Retains a new `LiveFrame` sharing any underlying off-GC batch buffers.
      def retain : LiveFrame
        raise Error.new("Cannot retain a released LiveFrame") if @released.get
        LiveFrame.new(@metadata, @schema, @batch.try(&.retain))
      end

      # Encodes this frame into an official Arrow Flight `FlightData` message:
      # - `WireFormat::Json` (default): `app_metadata` is UTF-8 JSON `FrameMetadata`,
      #   `data_body` is Arrow IPC Stream bytes for frames with a batch or schema.
      # - `WireFormat::Bincode`: `app_metadata` is Rust `bincode` v1 `SeqlMetadata`,
      #   `data_header` is empty, `data_body` is empty for `Schema`/`Expire`/
      #   `Heartbeat`/`Complete`/`Warning` and Arrow IPC Stream bytes (Schema +
      #   RecordBatch + EOS) for `Data`/`Append`/`Update`/`Replace`.
      def to_flight_data(
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        wire_format : WireFormat = WireFormat::Json,
        primary_table : String? = nil,
      ) : Arrow::Flight::FlightData
        raise Error.new("Cannot encode a released LiveFrame") if @released.get

        if wire_format.bincode?
          meta_for_wire = if @metadata.kind.schema? && @metadata.columns.nil? && (s = @schema)
                            FrameMetadata.new(
                              kind: @metadata.kind,
                              table: @metadata.table,
                              shape: @metadata.shape,
                              columns: ColumnDef.from_schema(s, role: "field"),
                              watermark_ns: @metadata.watermark_ns,
                              seq_id: @metadata.seq_id,
                            )
                          else
                            @metadata
                          end

          meta_bytes = BincodeCodec.encode(meta_for_wire, primary_table: primary_table)
          body = case @metadata.kind
                 when FrameKind::Data, FrameKind::Append, FrameKind::Update, FrameKind::Replace
                   if b = @batch
                     target_schema = @schema || b.schema
                     io = IO::Memory.new
                     writer = Arrow::IPC::StreamWriter.new(io, target_schema, pool)
                     writer.write_schema(target_schema)
                     writer.write_batch(b, pool)
                     writer.finish
                     io.to_slice
                   else
                     Bytes.empty
                   end
                 else
                   Bytes.empty
                 end

          return Arrow::Flight::FlightData.new(
            data_header: Bytes.empty,
            app_metadata: meta_bytes,
            data_body: body,
          )
        end

        meta_bytes = @metadata.to_json_bytes
        body = if b = @batch
                 target_schema = @schema || b.schema
                 io = IO::Memory.new
                 writer = Arrow::IPC::StreamWriter.new(io, target_schema, pool)
                 writer.write_schema(target_schema)
                 writer.write_batch(b, pool)
                 writer.finish
                 io.to_slice
               elsif s = @schema
                 io = IO::Memory.new
                 writer = Arrow::IPC::StreamWriter.new(io, s, pool)
                 writer.write_schema(s)
                 writer.finish
                 io.to_slice
               else
                 Bytes.empty
               end

        Arrow::Flight::FlightData.new(
          app_metadata: meta_bytes,
          data_body: body,
        )
      end

      # Decodes a `LiveFrame` from a `Arrow::Flight::FlightData` message, allocating any
      # `RecordBatch` buffers from `pool`.
      #
      # Automatically detects wire format from `fd.app_metadata`:
      # - Starts with `'{'` (`0x7B`) -> JSON `FrameMetadata`
      # - Otherwise -> Rust `bincode` v1 `SeqlMetadata` via `BincodeCodec.decode`
      def self.from_flight_data(
        fd : Arrow::Flight::FlightData,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : LiveFrame
        if fd.app_metadata.empty?
          raise Error.new("FlightData missing app_metadata for LiveFrame")
        end

        is_json = fd.app_metadata[0] == '{'.ord.to_u8
        metadata = if is_json
                     FrameMetadata.from_json_bytes(fd.app_metadata)
                   else
                     BincodeCodec.decode(fd.app_metadata)
                   end

        if fd.data_body.empty?
          if !is_json && metadata.kind.schema? && (cols = metadata.columns)
            return new(metadata, schema: BincodeCodec.schema_from_columns(cols))
          end
          return new(metadata)
        end

        schema, batches = Arrow::IPC::StreamReader.decode_stream(fd.data_body, pool)
        if batches.empty?
          new(metadata, schema: schema, batch: nil)
        elsif batches.size == 1
          new(metadata, schema: schema, batch: batches[0])
        else
          batches.each(&.release)
          raise Error.new("Expected at most 1 RecordBatch in LiveFrame FlightData, got #{batches.size}")
        end
      end
    end

    # Stateful schema-once streaming encoder for `LiveFrame` -> `Arrow::Flight::FlightData`.
    #
    # Emits the Arrow IPC `Schema` FlatBuffer once per table (or whenever a
    # table's schema changes), and encodes subsequent `Data`/`Append`/`Update`/
    # `Replace` frames using ONLY the Arrow IPC `RecordBatch` encapsulated
    # message — eliminating repeated schema serialization overhead on high-rate
    # live streams while remaining compatible with both `WireFormat::Json` and
    # `WireFormat::Bincode`.
    class LiveStreamEncoder
      @sent_schemas = {} of String? => Arrow::Schema

      def initialize
      end

      def reset : Nil
        @sent_schemas.clear
      end

      def schema_sent?(table : String? = nil) : Bool
        @sent_schemas.has_key?(table)
      end

      def encode(
        frame : LiveFrame,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        wire_format : WireFormat = WireFormat::Json,
        primary_table : String? = nil,
      ) : Arrow::Flight::FlightData
        raise Error.new("Cannot encode a released LiveFrame") if frame.released?

        key = (wire_format.bincode? && primary_table && frame.table == primary_table) ? nil : frame.table

        if frame.kind.schema?
          if s = frame.schema
            @sent_schemas[key] = s
          end
          return frame.to_flight_data(pool, wire_format, primary_table)
        end

        if b = frame.batch
          target_schema = frame.schema || b.schema
          if @sent_schemas[key]? == target_schema
            # Schema already transmitted for this table: emit ONLY the RecordBatch IPC message!
            meta_bytes = if wire_format.bincode?
                           BincodeCodec.encode(frame.metadata, primary_table: primary_table)
                         else
                           frame.metadata.to_json_bytes
                         end
            io = IO::Memory.new
            Arrow::IPC::WireCodec.write_record_batch(io, b, pool)
            return Arrow::Flight::FlightData.new(
              data_header: Bytes.empty,
              app_metadata: meta_bytes,
              data_body: io.to_slice,
            )
          else
            @sent_schemas[key] = target_schema
            return frame.to_flight_data(pool, wire_format, primary_table)
          end
        end

        frame.to_flight_data(pool, wire_format, primary_table)
      end
    end

    # Stateful schema-once streaming decoder pairing with `LiveStreamEncoder`
    # (and also accepting self-contained full-stream `FlightData` frames).
    class LiveStreamDecoder
      @known_schemas = {} of String? => Arrow::Schema

      def initialize
      end

      def reset : Nil
        @known_schemas.clear
      end

      def known_schema(table : String? = nil) : Arrow::Schema?
        @known_schemas[table]?
      end

      def decode(
        fd : Arrow::Flight::FlightData,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : LiveFrame
        if fd.app_metadata.empty?
          raise Error.new("FlightData missing app_metadata for LiveFrame")
        end

        is_json = fd.app_metadata[0] == '{'.ord.to_u8
        metadata = if is_json
                     FrameMetadata.from_json_bytes(fd.app_metadata)
                   else
                     BincodeCodec.decode(fd.app_metadata)
                   end

        if fd.data_body.empty?
          if !is_json && metadata.kind.schema? && (cols = metadata.columns)
            synth = BincodeCodec.schema_from_columns(cols)
            @known_schemas[metadata.table] = synth
            return LiveFrame.new(metadata, schema: synth)
          end
          return LiveFrame.new(metadata)
        end

        io = IO::Memory.new(fd.data_body, writable: false)
        first = Arrow::IPC::WireCodec.read_encapsulated_message(io)
        return LiveFrame.new(metadata) unless first

        msg_table, body = first
        header_type = msg_table.get_u8(1, 0_u8)

        case header_type
        when Arrow::IPC::MESSAGE_HEADER_SCHEMA
          schema_tbl = msg_table.get_table(2) || raise Error.new("Arrow IPC Schema message missing header table")
          schema = Arrow::IPC::MetadataCodec.parse_schema(schema_tbl)
          @known_schemas[metadata.table] = schema

          # Read optional following RecordBatch message
          if second = Arrow::IPC::WireCodec.read_encapsulated_message(io)
            rb_msg, rb_body = second
            rb_type = rb_msg.get_u8(1, 0_u8)
            if rb_type == Arrow::IPC::MESSAGE_HEADER_RECORD_BATCH
              rb_tbl = rb_msg.get_table(2) || raise Error.new("Arrow IPC RecordBatch message missing header table")
              batch = Arrow::IPC::WireCodec.decode_record_batch(rb_tbl, rb_body, schema, pool)
              return LiveFrame.new(metadata, schema: schema, batch: batch)
            end
          end

          LiveFrame.new(metadata, schema: schema, batch: nil)
        when Arrow::IPC::MESSAGE_HEADER_RECORD_BATCH
          schema = @known_schemas[metadata.table]? ||
                   raise Error.new("Received schema-omitted LiveFrame for table #{metadata.table.inspect} before Schema frame")
          rb_tbl = msg_table.get_table(2) || raise Error.new("Arrow IPC RecordBatch message missing header table")
          batch = Arrow::IPC::WireCodec.decode_record_batch(rb_tbl, body, schema, pool)
          LiveFrame.new(metadata, schema: schema, batch: batch)
        else
          raise Error.new("Unexpected Arrow IPC message header_type=#{header_type} in LiveFrame")
        end
      end
    end
  end
end

require "./bincode"
