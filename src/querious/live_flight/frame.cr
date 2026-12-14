require "json"
require "querious-flight-sql"
require "querious-arrow-ipc"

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

      def self.from_schema(schema : Columnar::Schema, role : String = "data") : Array(ColumnDef)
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

    # JSON-serializable frame envelope stored in `Flight::FlightData#app_metadata`.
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
    class LiveFrame
      getter metadata : FrameMetadata
      getter schema : Columnar::Schema?
      getter batch : Columnar::RecordBatch?

      @released = Atomic(Bool).new(false)

      def initialize(
        @metadata : FrameMetadata,
        @schema : Columnar::Schema? = nil,
        @batch : Columnar::RecordBatch? = nil,
      )
      end

      def kind : FrameKind
        @metadata.kind
      end

      def table : String?
        @metadata.table
      end

      def released? : Bool
        @released.get
      end

      # Convenience constructors for each `FrameKind`.
      def self.schema(
        schema : Columnar::Schema,
        shape : ResponseShape = ResponseShape::Table,
        table : String? = nil,
        columns : Array(ColumnDef)? = nil,
        watermark_ns : Int64? = nil,
      ) : LiveFrame
        meta = FrameMetadata.new(
          kind: FrameKind::Schema,
          table: table,
          shape: shape,
          columns: columns,
          watermark_ns: watermark_ns,
        )
        new(meta, schema: schema)
      end

      def self.data(
        batch : Columnar::RecordBatch,
        table : String? = nil,
        start_row_id : Int64? = nil,
        watermark_ns : Int64? = nil,
      ) : LiveFrame
        meta = FrameMetadata.new(
          kind: FrameKind::Data,
          table: table,
          start_row_id: start_row_id,
          watermark_ns: watermark_ns,
        )
        new(meta, schema: batch.schema, batch: batch)
      end

      def self.append(
        batch : Columnar::RecordBatch,
        table : String? = nil,
        start_row_id : Int64? = nil,
        watermark_ns : Int64? = nil,
      ) : LiveFrame
        meta = FrameMetadata.new(
          kind: FrameKind::Append,
          table: table,
          start_row_id: start_row_id,
          watermark_ns: watermark_ns,
        )
        new(meta, schema: batch.schema, batch: batch)
      end

      def self.update(
        batch : Columnar::RecordBatch,
        row_id : Int64? = nil,
        table : String? = nil,
        watermark_ns : Int64? = nil,
      ) : LiveFrame
        meta = FrameMetadata.new(
          kind: FrameKind::Update,
          table: table,
          row_id: row_id,
          watermark_ns: watermark_ns,
        )
        new(meta, schema: batch.schema, batch: batch)
      end

      def self.expire(
        row_id : Int64,
        table : String? = nil,
        watermark_ns : Int64? = nil,
      ) : LiveFrame
        meta = FrameMetadata.new(
          kind: FrameKind::Expire,
          table: table,
          row_id: row_id,
          watermark_ns: watermark_ns,
        )
        new(meta)
      end

      def self.replace(
        batch : Columnar::RecordBatch,
        table : String? = nil,
        watermark_ns : Int64? = nil,
      ) : LiveFrame
        meta = FrameMetadata.new(
          kind: FrameKind::Replace,
          table: table,
          watermark_ns: watermark_ns,
        )
        new(meta, schema: batch.schema, batch: batch)
      end

      def self.heartbeat(
        watermark_ns : Int64,
        table : String? = nil,
      ) : LiveFrame
        meta = FrameMetadata.new(
          kind: FrameKind::Heartbeat,
          table: table,
          watermark_ns: watermark_ns,
        )
        new(meta)
      end

      def self.warning(
        code : String,
        message : String,
        table : String? = nil,
      ) : LiveFrame
        meta = FrameMetadata.new(
          kind: FrameKind::Warning,
          table: table,
          warning_code: code,
          warning_message: message,
        )
        new(meta)
      end

      def self.complete(
        stats : QueryStats = QueryStats.new,
        table : String? = nil,
      ) : LiveFrame
        meta = FrameMetadata.new(
          kind: FrameKind::Complete,
          table: table,
          stats: stats,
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
        pool : Columnar::MemoryPool = Columnar::MemoryPool.default,
        wire_format : WireFormat = WireFormat::Json,
        primary_table : String? = nil,
      ) : Flight::FlightData
        raise Error.new("Cannot encode a released LiveFrame") if @released.get

        if wire_format.bincode?
          meta_for_wire = if @metadata.kind.schema? && @metadata.columns.nil? && (s = @schema)
                            FrameMetadata.new(
                              kind: @metadata.kind,
                              table: @metadata.table,
                              shape: @metadata.shape,
                              columns: ColumnDef.from_schema(s, role: "field"),
                              watermark_ns: @metadata.watermark_ns,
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
                     writer = ArrowIpc::StreamWriter.new(io, target_schema, pool)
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

          return Flight::FlightData.new(
            data_header: Bytes.empty,
            app_metadata: meta_bytes,
            data_body: body,
          )
        end

        meta_bytes = @metadata.to_json_bytes
        body = if b = @batch
                 target_schema = @schema || b.schema
                 io = IO::Memory.new
                 writer = ArrowIpc::StreamWriter.new(io, target_schema, pool)
                 writer.write_schema(target_schema)
                 writer.write_batch(b, pool)
                 writer.finish
                 io.to_slice
               elsif s = @schema
                 io = IO::Memory.new
                 writer = ArrowIpc::StreamWriter.new(io, s, pool)
                 writer.write_schema(s)
                 writer.finish
                 io.to_slice
               else
                 Bytes.empty
               end

        Flight::FlightData.new(
          app_metadata: meta_bytes,
          data_body: body,
        )
      end

      # Decodes a `LiveFrame` from a `Flight::FlightData` message, allocating any
      # `RecordBatch` buffers from `pool`.
      #
      # Automatically detects wire format from `fd.app_metadata`:
      # - Starts with `'{'` (`0x7B`) -> JSON `FrameMetadata`
      # - Otherwise -> Rust `bincode` v1 `SeqlMetadata` via `BincodeCodec.decode`
      def self.from_flight_data(
        fd : Flight::FlightData,
        pool : Columnar::MemoryPool = Columnar::MemoryPool.default,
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

        schema, batches = ArrowIpc::StreamReader.decode_stream(fd.data_body, pool)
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
  end
end

require "./bincode"
