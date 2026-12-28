require "./frame"

module Colonnade
  module LiveFlight
    # Wire encoding format for `Arrow::Flight::FlightData#app_metadata` and framing rules.
    enum WireFormat
      Json
      Bincode
    end

    # Byte-for-byte compatible Rust `bincode` v1 (default little-endian fixed-width)
    # codec for `sequins-flight`'s `SeqlMetadata` enum.
    #
    # Wire rules (bincode 1.x defaults):
    # - Fixed-width little-endian integers (`u8`, `u32`, `u64`)
    # - Enum discriminants encoded as `u32` LE
    # - `Option<T>` encoded as `u8` (`0 = None`, `1 = Some` followed by `T`)
    # - `String` encoded as `u64` LE byte length followed by UTF-8 bytes
    # - `Vec<T>` encoded as `u64` LE element count followed by elements
    #
    # ```
    # meta = Colonnade::LiveFlight::FrameMetadata.new(
    #   kind: Colonnade::LiveFlight::FrameKind::Heartbeat,
    #   watermark_ns: 1_000_000_i64,
    #   seq_id: 42_u64,
    # )
    # bytes = Colonnade::LiveFlight::BincodeCodec.encode(meta)
    # decoded = Colonnade::LiveFlight::BincodeCodec.decode(bytes)
    # decoded.watermark_ns # => 1_000_000_i64
    # decoded.seq_id       # => 42_u64
    # ```
    module BincodeCodec
      extend self

      # Rust `SeqlMetadata::Schema` variant discriminant (`u32` LE).
      TAG_SCHEMA = 0_u32
      # Rust `SeqlMetadata::Data` variant discriminant (`u32` LE).
      TAG_DATA = 1_u32
      # Rust `SeqlMetadata::Append` variant discriminant (`u32` LE).
      TAG_APPEND = 2_u32
      # Rust `SeqlMetadata::Update` variant discriminant (`u32` LE).
      TAG_UPDATE = 3_u32
      # Rust `SeqlMetadata::Expire` variant discriminant (`u32` LE).
      TAG_EXPIRE = 4_u32
      # Rust `SeqlMetadata::Replace` variant discriminant (`u32` LE).
      TAG_REPLACE = 5_u32
      # Rust `SeqlMetadata::Heartbeat` variant discriminant (`u32` LE).
      TAG_HEARTBEAT = 6_u32
      # Rust `SeqlMetadata::Complete` variant discriminant (`u32` LE).
      TAG_COMPLETE = 7_u32
      # Rust `SeqlMetadata::Warning` variant discriminant (`u32` LE).
      TAG_WARNING = 8_u32

      # Rust `seql_ast::schema::ResponseShape::Table` discriminant (`u32` LE).
      SHAPE_TABLE = 0_u32
      # Rust `seql_ast::schema::ResponseShape::TimeSeries` discriminant (`u32` LE).
      SHAPE_TIME_SERIES = 1_u32
      # Rust `seql_ast::schema::ResponseShape::Heatmap` discriminant (`u32` LE).
      SHAPE_HEATMAP = 2_u32
      # Rust `seql_ast::schema::ResponseShape::TraceTree` discriminant (`u32` LE).
      SHAPE_TRACE_TREE = 3_u32
      # Rust `seql_ast::schema::ResponseShape::TraceTimeline` discriminant (`u32` LE).
      SHAPE_TRACE_TIMELINE = 4_u32
      # Rust `seql_ast::schema::ResponseShape::PatternGroups` discriminant (`u32` LE).
      SHAPE_PATTERN_GROUPS = 5_u32
      # Rust `seql_ast::schema::ResponseShape::Scalar` discriminant (`u32` LE).
      SHAPE_SCALAR = 6_u32

      # Rust `seql_ast::schema::DataType::String` discriminant (`u32` LE).
      TYPE_STRING = 0_u32
      # Rust `seql_ast::schema::DataType::Int64` discriminant (`u32` LE).
      TYPE_INT64 = 1_u32
      # Rust `seql_ast::schema::DataType::UInt64` discriminant (`u32` LE).
      TYPE_UINT64 = 2_u32
      # Rust `seql_ast::schema::DataType::Float64` discriminant (`u32` LE).
      TYPE_FLOAT64 = 3_u32
      # Rust `seql_ast::schema::DataType::Bool` discriminant (`u32` LE).
      TYPE_BOOL = 4_u32
      # Rust `seql_ast::schema::DataType::Timestamp` discriminant (`u32` LE).
      TYPE_TIMESTAMP = 5_u32
      # Rust `seql_ast::schema::DataType::Duration` discriminant (`u32` LE).
      TYPE_DURATION = 6_u32
      # Rust `seql_ast::schema::DataType::Status` discriminant (`u32` LE).
      TYPE_STATUS = 7_u32
      # Rust `seql_ast::schema::DataType::SpanKind` discriminant (`u32` LE).
      TYPE_SPAN_KIND = 8_u32
      # Rust `seql_ast::schema::DataType::Severity` discriminant (`u32` LE).
      TYPE_SEVERITY = 9_u32
      # Rust `seql_ast::schema::DataType::List` discriminant (`u32` LE).
      TYPE_LIST = 10_u32
      # Rust `seql_ast::schema::DataType::Struct` discriminant (`u32` LE).
      TYPE_STRUCT = 11_u32

      # Rust `seql_ast::schema::ColumnRole::GroupKey` discriminant (`u32` LE).
      ROLE_GROUP_KEY = 0_u32
      # Rust `seql_ast::schema::ColumnRole::Aggregation` discriminant (`u32` LE).
      ROLE_AGGREGATION = 1_u32
      # Rust `seql_ast::schema::ColumnRole::Field` discriminant (`u32` LE).
      ROLE_FIELD = 2_u32
      # Rust `seql_ast::schema::ColumnRole::Computed` discriminant (`u32` LE).
      ROLE_COMPUTED = 3_u32
      # Rust `seql_ast::schema::ColumnRole::Navigation` discriminant (`u32` LE).
      ROLE_NAVIGATION = 4_u32
      # Rust `seql_ast::schema::ColumnRole::TraceGroup` discriminant (`u32` LE).
      ROLE_TRACE_GROUP = 5_u32
      # Rust `seql_ast::schema::ColumnRole::RowId` discriminant (`u32` LE).
      ROLE_ROW_ID = 6_u32

      # Maximum allowed nesting depth for recursive `List` and `Struct` column types.
      MAX_TYPE_DEPTH = 64

      # Optional v2 trailing extension magic (`"QLV2"`) appended AFTER a valid
      # Rust bincode v1 `SeqlMetadata` payload when `seq_id` or rich Colonnade
      # column types (`Int8`/`Int16`/`Int32`, `UInt8`/`UInt16`/`UInt32`, `Float32`,
      # `Date32`, `Timestamp`/`Duration` unit and timezone) need lossless
      # preservation without breaking v1 decoders.
      V2_MAGIC = Bytes[0x51_u8, 0x4C_u8, 0x56_u8, 0x32_u8] # "QLV2"
      # QLV2 trailer flag bit indicating a trailing `u64` LE `seq_id` cursor is present.
      V2_FLAG_SEQ_ID = 0x01_u8
      # QLV2 trailer flag bit indicating canonical column type strings are present.
      V2_FLAG_COL_TYPES = 0x02_u8

      # Encodes `FrameMetadata` into exact Rust `bincode` v1 `SeqlMetadata` bytes,
      # appending an optional v2 trailer only when needed to preserve `seq_id` or
      # non-v1-native column types (set `v1_only: true` to force bare v1 output).
      def encode(
        meta : FrameMetadata,
        primary_table : String? = nil,
        v1_only : Bool = false,
      ) : Bytes
        io = IO::Memory.new
        table = effective_table(meta.table, primary_table)

        case meta.kind
        when FrameKind::Schema
          write_u32(io, TAG_SCHEMA)
          write_option_string(io, table)
          write_u32(io, response_shape_to_u32(meta.shape || ResponseShape::Table))
          cols = meta.columns || [] of ColumnDef
          write_u64(io, cols.size.to_u64)
          cols.each { |col| write_column_def(io, col) }
          write_u64(io, to_u64(meta.watermark_ns))
        when FrameKind::Data
          write_u32(io, TAG_DATA)
          write_option_string(io, table)
        when FrameKind::Append
          write_u32(io, TAG_APPEND)
          write_option_string(io, table)
          write_u64(io, to_u64(meta.start_row_id))
          write_u64(io, to_u64(meta.watermark_ns))
        when FrameKind::Update
          write_u32(io, TAG_UPDATE)
          write_option_string(io, table)
          write_u64(io, to_u64(meta.row_id))
          write_u64(io, to_u64(meta.watermark_ns))
        when FrameKind::Expire
          write_u32(io, TAG_EXPIRE)
          write_option_string(io, table)
          write_u64(io, to_u64(meta.row_id))
          write_u64(io, to_u64(meta.watermark_ns))
        when FrameKind::Replace
          write_u32(io, TAG_REPLACE)
          write_option_string(io, table)
          write_u64(io, to_u64(meta.watermark_ns))
        when FrameKind::Heartbeat
          write_u32(io, TAG_HEARTBEAT)
          write_u64(io, to_u64(meta.watermark_ns))
        when FrameKind::Complete
          stats = meta.stats || QueryStats.new
          write_u32(io, TAG_COMPLETE)
          write_u64(io, to_u64(stats.execution_time_us))
          write_u64(io, to_u64(stats.rows_scanned))
          write_u64(io, to_u64(stats.bytes_read))
          write_u64(io, to_u64(stats.rows_returned))
          write_u32(io, to_u32(stats.warning_count))
        when FrameKind::Warning
          write_u32(io, TAG_WARNING)
          write_u32(io, warning_code_to_u32(meta.warning_code))
          write_string(io, meta.warning_message || "")
        end

        unless v1_only
          has_seq = !meta.seq_id.nil?
          cols = meta.kind.schema? ? meta.columns : nil
          has_rich_types = cols ? cols.any? { |c| needs_v2_type_preservation?(c.data_type) } : false
          if has_seq || has_rich_types
            flags = 0_u8
            flags |= V2_FLAG_SEQ_ID if has_seq
            flags |= V2_FLAG_COL_TYPES if has_rich_types
            io.write(V2_MAGIC)
            write_u8(io, flags)
            if sid = meta.seq_id
              write_u64(io, sid)
            end
            if has_rich_types && cols
              write_u64(io, cols.size.to_u64)
              cols.each { |c| write_string(io, canonical_type_string(c.data_type)) }
            end
          end
        end

        io.to_slice
      end

      # Decodes Rust `bincode` v1 `SeqlMetadata` bytes (plus optional QLV2 extension trailer)
      # into `FrameMetadata`.
      def decode(bytes : Bytes) : FrameMetadata
        raise Error.new("Empty bincode SeqlMetadata payload") if bytes.empty?
        reader = Reader.new(bytes)
        tag = reader.read_u32

        meta = case tag
               when TAG_SCHEMA
                 table = reader.read_option_string
                 shape = u32_to_response_shape(reader.read_u32)
                 columns = read_column_defs(reader, 0)
                 watermark_ns = reader.read_u64.to_i64!
                 FrameMetadata.new(
                   kind: FrameKind::Schema,
                   table: table,
                   shape: shape,
                   columns: columns,
                   watermark_ns: watermark_ns,
                 )
               when TAG_DATA
                 table = reader.read_option_string
                 FrameMetadata.new(
                   kind: FrameKind::Data,
                   table: table,
                 )
               when TAG_APPEND
                 table = reader.read_option_string
                 start_row_id = reader.read_u64.to_i64!
                 watermark_ns = reader.read_u64.to_i64!
                 FrameMetadata.new(
                   kind: FrameKind::Append,
                   table: table,
                   start_row_id: start_row_id,
                   watermark_ns: watermark_ns,
                 )
               when TAG_UPDATE
                 table = reader.read_option_string
                 row_id = reader.read_u64.to_i64!
                 watermark_ns = reader.read_u64.to_i64!
                 FrameMetadata.new(
                   kind: FrameKind::Update,
                   table: table,
                   row_id: row_id,
                   watermark_ns: watermark_ns,
                 )
               when TAG_EXPIRE
                 table = reader.read_option_string
                 row_id = reader.read_u64.to_i64!
                 watermark_ns = reader.read_u64.to_i64!
                 FrameMetadata.new(
                   kind: FrameKind::Expire,
                   table: table,
                   row_id: row_id,
                   watermark_ns: watermark_ns,
                 )
               when TAG_REPLACE
                 table = reader.read_option_string
                 watermark_ns = reader.read_u64.to_i64!
                 FrameMetadata.new(
                   kind: FrameKind::Replace,
                   table: table,
                   watermark_ns: watermark_ns,
                 )
               when TAG_HEARTBEAT
                 watermark_ns = reader.read_u64.to_i64!
                 FrameMetadata.new(
                   kind: FrameKind::Heartbeat,
                   watermark_ns: watermark_ns,
                 )
               when TAG_COMPLETE
                 execution_time_us = reader.read_u64.to_i64!
                 rows_scanned = reader.read_u64.to_i64!
                 bytes_read = reader.read_u64.to_i64!
                 rows_returned = reader.read_u64.to_i64!
                 warning_count = reader.read_u32.to_i64
                 stats = QueryStats.new(
                   rows_returned: rows_returned,
                   execution_time_us: execution_time_us,
                   warning_count: warning_count,
                   rows_scanned: rows_scanned,
                   bytes_read: bytes_read,
                 )
                 FrameMetadata.new(
                   kind: FrameKind::Complete,
                   stats: stats,
                 )
               when TAG_WARNING
                 code = reader.read_u32
                 message = reader.read_string
                 FrameMetadata.new(
                   kind: FrameKind::Warning,
                   warning_code: u32_to_warning_code(code),
                   warning_message: message,
                 )
               else
                 raise Error.new("Unknown bincode SeqlMetadata variant discriminant: #{tag}")
               end

        # Optional QLV2 trailing metadata (backward-compatible with pure v1 payloads)
        if reader.remaining >= 5 && reader.peek_bytes(4) == V2_MAGIC
          reader.skip(4)
          flags = reader.read_u8
          seq_id : UInt64? = nil
          if (flags & V2_FLAG_SEQ_ID) != 0_u8
            seq_id = reader.read_u64
          end
          cols = meta.columns
          if (flags & V2_FLAG_COL_TYPES) != 0_u8
            cnt = reader.read_u64
            if cnt > (reader.remaining // 8).to_u64
              raise Error.new("Truncated QLV2 column types vector: count #{cnt}")
            end
            exact_types = Array(String).new(cnt.to_i32) { reader.read_string }
            if cols && cols.size == exact_types.size
              cols = Array(ColumnDef).new(cols.size) do |i|
                ColumnDef.new(cols[i].name, exact_types[i], cols[i].role)
              end
            end
          end
          meta = FrameMetadata.new(
            kind: meta.kind,
            table: meta.table,
            shape: meta.shape,
            columns: cols,
            watermark_ns: meta.watermark_ns,
            start_row_id: meta.start_row_id,
            row_id: meta.row_id,
            warning_code: meta.warning_code,
            warning_message: meta.warning_message,
            stats: meta.stats,
            seq_id: seq_id || meta.seq_id,
          )
        end

        meta
      end

      # Maps `ResponseShape` to its exact Rust `seql_ast::schema::ResponseShape` discriminant.
      def response_shape_to_u32(shape : ResponseShape) : UInt32
        case shape
        when ResponseShape::Table         then SHAPE_TABLE
        when ResponseShape::TimeSeries    then SHAPE_TIME_SERIES
        when ResponseShape::Heatmap       then SHAPE_HEATMAP
        when ResponseShape::TraceTree     then SHAPE_TRACE_TREE
        when ResponseShape::TraceTimeline then SHAPE_TRACE_TIMELINE
        when ResponseShape::PatternGroups then SHAPE_PATTERN_GROUPS
        when ResponseShape::Scalar        then SHAPE_SCALAR
        else
          SHAPE_TABLE
        end
      end

      # Maps a Rust `seql_ast::schema::ResponseShape` discriminant to `ResponseShape`.
      def u32_to_response_shape(tag : UInt32) : ResponseShape
        case tag
        when SHAPE_TABLE          then ResponseShape::Table
        when SHAPE_TIME_SERIES    then ResponseShape::TimeSeries
        when SHAPE_HEATMAP        then ResponseShape::Heatmap
        when SHAPE_TRACE_TREE     then ResponseShape::TraceTree
        when SHAPE_TRACE_TIMELINE then ResponseShape::TraceTimeline
        when SHAPE_PATTERN_GROUPS then ResponseShape::PatternGroups
        when SHAPE_SCALAR         then ResponseShape::Scalar
        else
          raise Error.new("Unknown bincode ResponseShape discriminant: #{tag}")
        end
      end

      # Maps a `ColumnDef#role` string to its Rust `seql_ast::schema::ColumnRole` discriminant.
      def column_role_to_u32(role : String) : UInt32
        case role.strip.downcase
        when "group_key", "groupkey"     then ROLE_GROUP_KEY
        when "aggregation"               then ROLE_AGGREGATION
        when "field", "data"             then ROLE_FIELD
        when "computed"                  then ROLE_COMPUTED
        when "navigation"                then ROLE_NAVIGATION
        when "trace_group", "tracegroup" then ROLE_TRACE_GROUP
        when "row_id", "rowid"           then ROLE_ROW_ID
        else
          ROLE_FIELD
        end
      end

      # Maps a Rust `seql_ast::schema::ColumnRole` discriminant to its canonical snake_case string.
      def u32_to_column_role(tag : UInt32) : String
        case tag
        when ROLE_GROUP_KEY   then "group_key"
        when ROLE_AGGREGATION then "aggregation"
        when ROLE_FIELD       then "field"
        when ROLE_COMPUTED    then "computed"
        when ROLE_NAVIGATION  then "navigation"
        when ROLE_TRACE_GROUP then "trace_group"
        when ROLE_ROW_ID      then "row_id"
        else
          raise Error.new("Unknown bincode ColumnRole discriminant: #{tag}")
        end
      end

      # Maps a `WarningCode` string to a Rust `u32` code.
      # Parses numeric strings directly, maps well-known warning names, and defaults to `1_u32`.
      def warning_code_to_u32(code : String?) : UInt32
        return 1_u32 unless code
        normalized = code.strip
        if parsed = normalized.to_u32?
          return parsed
        end

        case normalized.downcase
        when "result_truncated", "truncated"                   then 0_u32
        when "slow_query"                                      then 1_u32
        when "approximate_result"                              then 2_u32
        when "schema_resolution_fallback"                      then 3_u32
        when "execution_error", "local_leg_error", "leg_error" then 4_u32
        when "peer_unavailable"                                then 5_u32
        when "slow_consumer"                                   then 6_u32
        when "replay_gap"                                      then 7_u32
        else
          1_u32
        end
      end

      # Maps a Rust `u32` warning code back to a `WarningCode` string.
      def u32_to_warning_code(code : UInt32) : String
        case code
        when 0_u32 then "result_truncated"
        when 1_u32 then "slow_query"
        when 2_u32 then "approximate_result"
        when 3_u32 then "schema_resolution_fallback"
        when 4_u32 then "execution_error"
        when 5_u32 then "peer_unavailable"
        when 6_u32 then "slow_consumer"
        when 7_u32 then "replay_gap"
        else
          code.to_s
        end
      end

      # Maps a Colonnade `DataType` string to its top-level Rust `SeqlDataType` discriminant.
      def data_type_tag(type_str : String) : UInt32
        s = type_str.strip
        lower = s.downcase

        return TYPE_LIST if extract_wrapped(s, "list")
        return TYPE_STRUCT if extract_wrapped(s, "struct")
        if dict_inner = extract_wrapped(s, "dictionary")
          parts = split_top_level_commas(dict_inner)
          return parts.size >= 2 ? data_type_tag(parts[1]) : TYPE_STRING
        end
        return TYPE_TIMESTAMP if lower == "timestamp" || lower.starts_with?("timestamp(")
        return TYPE_DURATION if lower == "duration" || lower.starts_with?("duration(")

        case lower
        when "string", "utf8", "utf8view", "largeutf8", "binary", "binaryview", "largebinary", "null"
          TYPE_STRING
        when "int64", "int32", "int16", "int8", "i64", "i32", "i16", "i8"
          TYPE_INT64
        when "uint64", "uint32", "uint16", "uint8", "u64", "u32", "u16", "u8"
          TYPE_UINT64
        when "float64", "float32", "f64", "f32", "double", "float"
          TYPE_FLOAT64
        when "boolean", "bool"
          TYPE_BOOL
        when "date32", "date64", "date"
          TYPE_TIMESTAMP
        when "status"
          TYPE_STATUS
        when "spankind", "span_kind"
          TYPE_SPAN_KIND
        when "severity"
          TYPE_SEVERITY
        else
          TYPE_STRING
        end
      end

      # Synthesizes a `Arrow::Schema` from decoded `ColumnDef` entries (used
      # when decoding bincode `Schema` frames whose `data_body` is empty).
      def schema_from_columns(columns : Array(ColumnDef)) : Arrow::Schema
        fields = columns.map do |col|
          Arrow::Field.new(col.name, columnar_data_type(col.data_type), nullable: true)
        end
        Arrow::Schema.new(fields)
      end

      # Converts a Colonnade or SeQL type string into a `Arrow::DataType`.
      def columnar_data_type(type_str : String, depth : Int32 = 0) : Arrow::DataType
        raise Error.new("DataType nesting depth exceeded") if depth > MAX_TYPE_DEPTH
        s = type_str.strip
        lower = s.downcase

        if list_inner = extract_wrapped(s, "list")
          elem = list_inner.empty? ? Arrow::DataType.utf8_view : columnar_data_type(list_inner, depth + 1)
          return Arrow::DataType.list(elem)
        end

        if struct_inner = extract_wrapped(s, "struct")
          fields = parse_struct_columns(struct_inner).map do |col|
            {col.name, columnar_data_type(col.data_type, depth + 1)}
          end
          return Arrow::DataType.struct_type(fields)
        end

        if dict_inner = extract_wrapped(s, "dictionary")
          parts = split_top_level_commas(dict_inner)
          if parts.size >= 2
            return Arrow::DataType.dictionary(
              columnar_data_type(parts[0], depth + 1),
              columnar_data_type(parts[1], depth + 1),
            )
          end
          return Arrow::DataType.dictionary
        end

        if lower == "timestamp" || lower.starts_with?("timestamp(")
          unit, tz = parse_timestamp_args(s)
          return Arrow::DataType.timestamp(unit, tz)
        end

        if lower == "duration" || lower.starts_with?("duration(")
          unit = parse_time_unit_arg(s)
          return Arrow::DataType.duration(unit)
        end

        case lower
        when "null"                 then Arrow::DataType.null
        when "boolean", "bool"      then Arrow::DataType.boolean
        when "int8", "i8"           then Arrow::DataType.int8
        when "int16", "i16"         then Arrow::DataType.int16
        when "int32", "i32"         then Arrow::DataType.int32
        when "int64", "i64"         then Arrow::DataType.int64
        when "uint8", "u8"          then Arrow::DataType.uint8
        when "uint16", "u16"        then Arrow::DataType.uint16
        when "uint32", "u32"        then Arrow::DataType.uint32
        when "uint64", "u64"        then Arrow::DataType.uint64
        when "float32", "f32"       then Arrow::DataType.float32
        when "float64", "f64"       then Arrow::DataType.float64
        when "binaryview", "binary" then Arrow::DataType.binary_view
        when "date32"               then Arrow::DataType.date32
        else
          Arrow::DataType.utf8_view
        end
      end

      # Returns `true` if `type_str` carries precision, width, or temporal metadata
      # that bare Rust bincode v1 `SeqlDataType` would otherwise lose (e.g., Int8/16/32,
      # UInt8/16/32, Float32, Date32, BinaryView, non-Nanosecond/timezone Timestamp/Duration).
      private def needs_v2_type_preservation?(type_str : String, depth : Int32 = 0) : Bool
        return false if depth > MAX_TYPE_DEPTH
        s = type_str.strip
        lower = s.downcase

        if list_inner = extract_wrapped(s, "list")
          return needs_v2_type_preservation?(list_inner, depth + 1)
        end
        if struct_inner = extract_wrapped(s, "struct")
          return parse_struct_columns(struct_inner).any? { |c| needs_v2_type_preservation?(c.data_type, depth + 1) }
        end
        if lower.starts_with?("timestamp(")
          unit, tz = parse_timestamp_args(s)
          return !unit.nanosecond? || !tz.nil?
        end
        if lower.starts_with?("duration(")
          unit = parse_time_unit_arg(s)
          return !unit.nanosecond?
        end

        case lower
        when "int8", "i8", "int16", "i16", "int32", "i32",
             "uint8", "u8", "uint16", "u16", "uint32", "u32",
             "float32", "f32", "date32", "binaryview", "binary", "null"
          true
        else
          false
        end
      end

      private def canonical_type_string(type_str : String) : String
        s = type_str.strip
        lower = s.downcase
        return "Status" if lower == "status"
        return "SpanKind" if lower == "spankind" || lower == "span_kind"
        return "Severity" if lower == "severity"
        if list_inner = extract_wrapped(s, "list")
          return "List<#{canonical_type_string(list_inner)}>"
        end
        if struct_inner = extract_wrapped(s, "struct")
          cols = parse_struct_columns(struct_inner)
          return "Struct<#{cols.map { |c| "#{c.name}: #{canonical_type_string(c.data_type)}" }.join(", ")}>"
        end
        columnar_data_type(s).to_s
      end

      private def effective_table(table : String?, primary_table : String?) : String?
        return nil if table.nil?
        return nil if primary_table && table == primary_table
        table
      end

      private def to_u64(val : Int64?) : UInt64
        return 0_u64 unless val
        val < 0_i64 ? 0_u64 : val.to_u64
      end

      private def to_u32(val : Int64) : UInt32
        return 0_u32 if val <= 0_i64
        return UInt32::MAX if val >= UInt32::MAX.to_i64
        val.to_u32
      end

      private def write_u8(io : IO, value : UInt8) : Nil
        io.write_byte(value)
      end

      private def write_u32(io : IO, value : UInt32) : Nil
        IO::ByteFormat::LittleEndian.encode(value, io)
      end

      private def write_u64(io : IO, value : UInt64) : Nil
        IO::ByteFormat::LittleEndian.encode(value, io)
      end

      private def write_string(io : IO, value : String) : Nil
        slice = value.to_slice
        write_u64(io, slice.size.to_u64)
        io.write(slice)
      end

      private def write_option_string(io : IO, value : String?) : Nil
        if v = value
          write_u8(io, 1_u8)
          write_string(io, v)
        else
          write_u8(io, 0_u8)
        end
      end

      private def write_column_def(io : IO, col : ColumnDef, depth : Int32 = 0) : Nil
        write_string(io, col.name)
        write_data_type(io, col.data_type, depth)
        write_u32(io, column_role_to_u32(col.role))
      end

      private def write_data_type(io : IO, type_str : String, depth : Int32 = 0) : Nil
        raise Error.new("Bincode DataType nesting depth exceeded") if depth > MAX_TYPE_DEPTH
        s = type_str.strip

        if list_inner = extract_wrapped(s, "list")
          write_u32(io, TYPE_LIST)
          write_data_type(io, list_inner.empty? ? "Utf8View" : list_inner, depth + 1)
          return
        end

        if struct_inner = extract_wrapped(s, "struct")
          cols = parse_struct_columns(struct_inner)
          write_u32(io, TYPE_STRUCT)
          write_u64(io, cols.size.to_u64)
          cols.each { |c| write_column_def(io, c, depth + 1) }
          return
        end

        if dict_inner = extract_wrapped(s, "dictionary")
          parts = split_top_level_commas(dict_inner)
          if parts.size >= 2
            write_data_type(io, parts[1], depth + 1)
          else
            write_u32(io, TYPE_STRING)
          end
          return
        end

        write_u32(io, data_type_tag(s))
      end

      private def read_column_defs(reader : Reader, depth : Int32) : Array(ColumnDef)
        count = reader.read_u64
        # Each ColumnDef requires at least 8 (name len) + 4 (data_type) + 4 (role) = 16 bytes.
        if count > (reader.remaining // 16).to_u64
          raise Error.new("Truncated bincode ColumnDef vector: count #{count} exceeds remaining #{reader.remaining} bytes")
        end
        Array(ColumnDef).new(count.to_i32) { read_column_def(reader, depth) }
      end

      private def read_column_def(reader : Reader, depth : Int32) : ColumnDef
        name = reader.read_string
        data_type = read_data_type(reader, depth)
        role = u32_to_column_role(reader.read_u32)
        ColumnDef.new(name, data_type, role)
      end

      private def read_data_type(reader : Reader, depth : Int32) : String
        raise Error.new("Bincode DataType nesting depth exceeded") if depth > MAX_TYPE_DEPTH
        tag = reader.read_u32
        case tag
        when TYPE_STRING    then "Utf8View"
        when TYPE_INT64     then "Int64"
        when TYPE_UINT64    then "UInt64"
        when TYPE_FLOAT64   then "Float64"
        when TYPE_BOOL      then "Boolean"
        when TYPE_TIMESTAMP then "Timestamp(Nanosecond)"
        when TYPE_DURATION  then "Duration(Nanosecond)"
        when TYPE_STATUS    then "Status"
        when TYPE_SPAN_KIND then "SpanKind"
        when TYPE_SEVERITY  then "Severity"
        when TYPE_LIST
          inner = read_data_type(reader, depth + 1)
          "List<#{inner}>"
        when TYPE_STRUCT
          cols = read_column_defs(reader, depth + 1)
          inner = cols.map { |c| "#{c.name}: #{c.data_type}" }.join(", ")
          "Struct<#{inner}>"
        else
          raise Error.new("Unknown bincode SeqlDataType discriminant: #{tag}")
        end
      end

      # Extracts the inner content of `Prefix<...>` or `Prefix(...)` (case-insensitive).
      private def extract_wrapped(s : String, prefix : String) : String?
        lower = s.downcase
        return nil unless lower.starts_with?(prefix)
        rest = s[prefix.size..]
        if rest.starts_with?('<') && rest.ends_with?('>')
          rest[1...-1].strip
        elsif rest.starts_with?('(') && rest.ends_with?(')')
          rest[1...-1].strip
        else
          nil
        end
      end

      private def split_top_level_commas(inner : String) : Array(String)
        result = [] of String
        return result if inner.empty?

        depth = 0
        start = 0
        inner.each_char_with_index do |ch, idx|
          case ch
          when '<', '('
            depth += 1
          when '>', ')'
            depth -= 1 if depth > 0
          when ','
            if depth == 0
              part = inner[start...idx].strip
              result << part unless part.empty?
              start = idx + 1
            end
          end
        end
        tail = inner[start..].strip
        result << tail unless tail.empty?
        result
      end

      private def parse_struct_columns(inner : String) : Array(ColumnDef)
        split_top_level_commas(inner).map do |entry|
          parts = entry.split(':', 2)
          if parts.size == 2
            ColumnDef.new(parts[0].strip, parts[1].strip, "field")
          else
            ColumnDef.new(entry.strip, "Utf8View", "field")
          end
        end
      end

      private def parse_time_unit(token : String) : Arrow::TimeUnit
        case token.strip.downcase
        when "second", "s", "sec"         then Arrow::TimeUnit::Second
        when "millisecond", "ms", "milli" then Arrow::TimeUnit::Millisecond
        when "microsecond", "us", "micro" then Arrow::TimeUnit::Microsecond
        when "nanosecond", "ns", "nano"   then Arrow::TimeUnit::Nanosecond
        else
          Arrow::TimeUnit::Nanosecond
        end
      end

      private def parse_time_unit_arg(s : String) : Arrow::TimeUnit
        if inner = extract_wrapped(s, "duration")
          parts = split_top_level_commas(inner)
          return parse_time_unit(parts[0]) unless parts.empty?
        end
        Arrow::TimeUnit::Nanosecond
      end

      private def parse_timestamp_args(s : String) : {Arrow::TimeUnit, String?}
        if inner = extract_wrapped(s, "timestamp")
          parts = split_top_level_commas(inner)
          unit = parts.empty? ? Arrow::TimeUnit::Nanosecond : parse_time_unit(parts[0])
          tz = if parts.size >= 2
                 raw = parts[1].strip
                 raw = raw[1...-1] if raw.size >= 2 && raw.starts_with?('"') && raw.ends_with?('"')
                 raw.empty? || raw == "nil" || raw == "None" ? nil : raw
               end
          return {unit, tz}
        end
        {Arrow::TimeUnit::Nanosecond, nil}
      end

      private class Reader
        def initialize(@bytes : Bytes, @pos : Int32 = 0)
        end

        def remaining : Int32
          @bytes.size - @pos
        end

        def peek_bytes(n : Int32) : Bytes
          ensure_available(n)
          @bytes[@pos, n]
        end

        def skip(n : Int32) : Nil
          ensure_available(n)
          @pos += n
        end

        def read_u8 : UInt8
          ensure_available(1)
          v = @bytes[@pos]
          @pos += 1
          v
        end

        def read_u32 : UInt32
          ensure_available(4)
          v = IO::ByteFormat::LittleEndian.decode(UInt32, @bytes[@pos, 4])
          @pos += 4
          v
        end

        def read_u64 : UInt64
          ensure_available(8)
          v = IO::ByteFormat::LittleEndian.decode(UInt64, @bytes[@pos, 8])
          @pos += 8
          v
        end

        def read_string : String
          len = read_u64
          if len > remaining.to_u64
            raise Error.new("Truncated bincode string: expected #{len} bytes, only #{remaining} remaining")
          end
          len_i32 = len.to_i32
          str = String.new(@bytes[@pos, len_i32])
          @pos += len_i32
          str
        end

        def read_option_string : String?
          tag = read_u8
          case tag
          when 0_u8 then nil
          when 1_u8 then read_string
          else
            raise Error.new("Invalid bincode Option tag: #{tag}")
          end
        end

        private def ensure_available(n : Int32) : Nil
          if remaining < n
            raise Error.new("Unexpected EOF in bincode payload: need #{n} bytes, only #{remaining} remaining")
          end
        end
      end
    end
  end
end
