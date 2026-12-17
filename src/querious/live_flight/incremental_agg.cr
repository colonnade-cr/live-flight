require "./stream"

module Querious
  module LiveFlight
    # Aggregate functions maintained incrementally by `IncrementalLiveAggregator`.
    enum LiveAggFunc : UInt8
      CountAll
      Count
      Sum
      Min
      Max
      Avg
    end

    # Specification for a single incrementally maintained aggregate column.
    struct LiveAggSpec
      getter func : LiveAggFunc
      getter input_column : String?
      getter alias_name : String
      getter output_type : Columnar::DataType?
      getter snapshot_count_column : String?

      def initialize(
        @func : LiveAggFunc,
        @input_column : String? = nil,
        alias_name : String? = nil,
        @output_type : Columnar::DataType? = nil,
        @snapshot_count_column : String? = nil,
      )
        @alias_name = alias_name || default_alias
      end

      def self.count_all(alias_name : String = "count") : LiveAggSpec
        new(LiveAggFunc::CountAll, nil, alias_name, Columnar::DataType.int64)
      end

      def self.count(column : String, alias_name : String? = nil) : LiveAggSpec
        new(LiveAggFunc::Count, column, alias_name || "count(#{column})", Columnar::DataType.int64)
      end

      def self.sum(column : String, alias_name : String? = nil) : LiveAggSpec
        new(LiveAggFunc::Sum, column, alias_name || "sum(#{column})")
      end

      def self.min(column : String, alias_name : String? = nil) : LiveAggSpec
        new(LiveAggFunc::Min, column, alias_name || "min(#{column})")
      end

      def self.max(column : String, alias_name : String? = nil) : LiveAggSpec
        new(LiveAggFunc::Max, column, alias_name || "max(#{column})")
      end

      def self.avg(
        column : String,
        alias_name : String? = nil,
        snapshot_count_column : String? = nil,
      ) : LiveAggSpec
        new(
          LiveAggFunc::Avg,
          column,
          alias_name || "avg(#{column})",
          Columnar::DataType.float64,
          snapshot_count_column: snapshot_count_column,
        )
      end

      def resolved_output_type(input_schema : Columnar::Schema) : Columnar::DataType
        if ot = @output_type
          return ot
        end
        case @func
        when LiveAggFunc::CountAll, LiveAggFunc::Count
          Columnar::DataType.int64
        when LiveAggFunc::Avg
          Columnar::DataType.float64
        when LiveAggFunc::Sum
          col_name = @input_column || raise ArgumentError.new("SUM requires input_column")
          dt = input_schema.field(col_name).data_type
          dt.float? ? Columnar::DataType.float64 : Columnar::DataType.int64
        when LiveAggFunc::Min, LiveAggFunc::Max
          col_name = @input_column || raise ArgumentError.new("#{@func} requires input_column")
          input_schema.field(col_name).data_type
        else
          Columnar::DataType.float64
        end
      end

      private def default_alias : String
        case @func
        when LiveAggFunc::CountAll then "count"
        when LiveAggFunc::Count    then "count(#{@input_column})"
        when LiveAggFunc::Sum      then "sum(#{@input_column})"
        when LiveAggFunc::Min      then "min(#{@input_column})"
        when LiveAggFunc::Max      then "max(#{@input_column})"
        when LiveAggFunc::Avg      then "avg(#{@input_column})"
        else                            "agg"
        end
      end
    end

    # Incremental $O(\Delta)$ live aggregator for reactive aggregated queries.
    #
    # Eliminates the naive live-query antipattern of re-running `SELECT *` across
    # cold storage + all cluster peers every 100ms:
    #
    # 1. Initializes per-group running aggregate state (`COUNT`, `SUM`, `MIN`,
    #    `MAX`, `AVG`) ONCE from a single pushed-down snapshot query (via
    #    `#seed_from_snapshot`, `#seed_from_partial_snapshot`, or initial raw batches).
    # 2. Incrementally folds each incoming `HotOnly` delta `Append` batch in
    #    $O(\Delta)$ directly into the per-group state table.
    # 3. Materializes and emits debounced `FrameKind::Replace` frames in
    #    $O(\text{groups})$ on the configured `debounce_interval`.
    #
    # Thread-safe and off-GC leak-free.
    class IncrementalLiveAggregator
      alias KeyScalar = Int64 | Int32 | UInt64 | UInt32 | Float64 | Float32 | String | Bool | Nil

      private class AggCell
        property count : Int64 = 0_i64
        property sum_i64 : Int64 = 0_i64
        property sum_f64 : Float64 = 0.0
        property min_i64 : Int64 = Int64::MAX
        property max_i64 : Int64 = Int64::MIN
        property min_f64 : Float64 = Float64::INFINITY
        property max_f64 : Float64 = -Float64::INFINITY
        property min_str : String? = nil
        property max_str : String? = nil
        property has_value : Bool = false
      end

      private class GroupState
        getter key_values : Array(KeyScalar)
        getter cells : Array(AggCell)

        def initialize(@key_values : Array(KeyScalar), num_aggs : Int32)
          @cells = Array(AggCell).new(num_aggs) { AggCell.new }
        end
      end

      getter input_schema : Columnar::Schema
      getter group_columns : Array(String)
      getter agg_specs : Array(LiveAggSpec)
      getter output_schema : Columnar::Schema
      getter debounce_interval : Time::Span
      getter pool : Columnar::MemoryPool

      @mutex = Mutex.new
      @groups = {} of Array(KeyScalar) => GroupState
      @group_col_indices : Array(Int32)
      @agg_col_indices : Array(Int32?)
      @agg_out_types : Array(Columnar::DataType)
      @snapshot_runs = Atomic(Int64).new(0_i64)
      @deltas_folded = Atomic(Int64).new(0_i64)
      @delta_batches_folded = Atomic(Int64).new(0_i64)
      @replace_frames_emitted = Atomic(Int64).new(0_i64)

      def initialize(
        @input_schema : Columnar::Schema,
        @group_columns : Array(String),
        @agg_specs : Array(LiveAggSpec),
        @debounce_interval : Time::Span = 100.milliseconds,
        @pool : Columnar::MemoryPool = Columnar::MemoryPool.default,
      )
        @group_col_indices = @group_columns.map { |name| @input_schema.index_of(name) }
        @agg_col_indices = @agg_specs.map do |spec|
          if col = spec.input_column
            @input_schema.index_of(col)
          else
            nil
          end
        end
        @agg_out_types = @agg_specs.map(&.resolved_output_type(@input_schema))

        out_fields = [] of Columnar::Field
        @group_col_indices.each do |idx|
          out_fields << @input_schema[idx]
        end
        @agg_specs.each_with_index do |spec, i|
          nullable = !(spec.func.count_all? || spec.func.count?)
          out_fields << Columnar::Field.new(spec.alias_name, @agg_out_types[i], nullable: nullable)
        end
        @output_schema = Columnar::Schema.new(out_fields)
      end

      def snapshot_runs : Int64
        @snapshot_runs.get
      end

      def deltas_folded : Int64
        @deltas_folded.get
      end

      def delta_batches_folded : Int64
        @delta_batches_folded.get
      end

      def replace_frames_emitted : Int64
        @replace_frames_emitted.get
      end

      def group_count : Int32
        @mutex.synchronize { @groups.size }
      end

      def reset : Nil
        @mutex.synchronize { @groups.clear }
      end

      # Seeds running state from a single pushed-down aggregate snapshot result
      # whose columns match `group_columns` + `agg_specs` (i.e. `output_schema`,
      # or any schema containing the group columns and aggregate alias columns).
      #
      # For `AVG` specs, recovers exact `(sum, count)` using:
      # 1. `spec.snapshot_count_column` (if configured),
      # 2. the optional `count_column` parameter,
      # 3. a companion `COUNT(col)` or `COUNT(*)` spec in `agg_specs`,
      # 4. or `count = 1` fallback if no count column is available.
      #
      # Does NOT release the caller's batches.
      def seed_from_snapshot(
        batches : Enumerable(Columnar::RecordBatch),
        count_column : String? = nil,
      ) : Int64
        @snapshot_runs.add(1_i64)
        seeded_groups = 0_i64

        @mutex.synchronize do
          batches.each do |batch|
            next if batch.empty?
            sch = batch.schema
            sel = batch.selection
            grp_indices = @group_columns.map { |name| sch.index_of(name) }

            # Locate aggregate value columns & companion count columns for AVG
            val_indices = @agg_specs.map { |spec| sch.index_of(spec.alias_name) }
            avg_count_indices = @agg_specs.map do |spec|
              if spec.func.avg?
                cname = spec.snapshot_count_column || count_column || infer_count_column_for(spec)
                cname ? sch.index_of?(cname) : nil
              else
                nil
              end
            end

            batch.row_count.times do |logical_r|
              r = sel ? sel[logical_r].to_i32 : logical_r
              key = extract_key(batch, grp_indices, r)
              state = @groups[key] ||= GroupState.new(key, @agg_specs.size)
              seeded_groups += 1_i64

              @agg_specs.each_with_index do |spec, a_idx|
                col = batch[val_indices[a_idx]]
                cell = state.cells[a_idx]
                next if col.null?(r)

                case spec.func
                when LiveAggFunc::CountAll, LiveAggFunc::Count
                  c = read_i64(col, r)
                  cell.count += c
                  cell.has_value = true
                when LiveAggFunc::Sum
                  if @agg_out_types[a_idx].float?
                    cell.sum_f64 += read_f64(col, r)
                  else
                    cell.sum_i64 += read_i64(col, r)
                  end
                  cell.has_value = true
                when LiveAggFunc::Min
                  fold_min(cell, col, r, @agg_out_types[a_idx])
                when LiveAggFunc::Max
                  fold_max(cell, col, r, @agg_out_types[a_idx])
                when LiveAggFunc::Avg
                  avg_val = read_f64(col, r)
                  cnt = if cidx = avg_count_indices[a_idx]
                          ccol = batch[cidx]
                          ccol.null?(r) ? 0_i64 : read_i64(ccol, r)
                        else
                          1_i64
                        end
                  if cnt > 0
                    cell.sum_f64 += avg_val * cnt.to_f64
                    cell.count += cnt
                    cell.has_value = true
                  end
                end
              end
            end
          end
        end

        seeded_groups
      end

      # Seeds running state from partial-aggregate snapshot batches where each
      # `AVG` spec is represented by two columns (`sum_col`, `count_col`), e.g.
      # from a pushed-down `PartialAggregate` query (`__state_i_0`, `__state_i_1`).
      #
      # `partial_batches` must follow `group_columns` followed by state columns
      # in `agg_specs` order (1 column for COUNT/SUM/MIN/MAX; 2 columns [sum, count] for AVG).
      def seed_from_partial_snapshot(partial_batches : Enumerable(Columnar::RecordBatch)) : Int64
        @snapshot_runs.add(1_i64)
        seeded_groups = 0_i64

        @mutex.synchronize do
          partial_batches.each do |batch|
            next if batch.empty?
            sel = batch.selection
            grp_count = @group_columns.size
            grp_indices = (0...grp_count).to_a

            batch.row_count.times do |logical_r|
              r = sel ? sel[logical_r].to_i32 : logical_r
              key = extract_key(batch, grp_indices, r)
              state = @groups[key] ||= GroupState.new(key, @agg_specs.size)
              seeded_groups += 1_i64

              col_cursor = grp_count
              @agg_specs.each_with_index do |spec, a_idx|
                cell = state.cells[a_idx]
                case spec.func
                when LiveAggFunc::CountAll, LiveAggFunc::Count
                  col = batch[col_cursor]
                  col_cursor += 1
                  unless col.null?(r)
                    cell.count += read_i64(col, r)
                    cell.has_value = true
                  end
                when LiveAggFunc::Sum
                  col = batch[col_cursor]
                  col_cursor += 1
                  unless col.null?(r)
                    if @agg_out_types[a_idx].float?
                      cell.sum_f64 += read_f64(col, r)
                    else
                      cell.sum_i64 += read_i64(col, r)
                    end
                    cell.has_value = true
                  end
                when LiveAggFunc::Min
                  col = batch[col_cursor]
                  col_cursor += 1
                  fold_min(cell, col, r, @agg_out_types[a_idx]) unless col.null?(r)
                when LiveAggFunc::Max
                  col = batch[col_cursor]
                  col_cursor += 1
                  fold_max(cell, col, r, @agg_out_types[a_idx]) unless col.null?(r)
                when LiveAggFunc::Avg
                  sum_col = batch[col_cursor]
                  cnt_col = batch[col_cursor + 1]
                  col_cursor += 2
                  if !sum_col.null?(r) && !cnt_col.null?(r)
                    cnt = read_i64(cnt_col, r)
                    if cnt > 0
                      cell.sum_f64 += read_f64(sum_col, r)
                      cell.count += cnt
                      cell.has_value = true
                    end
                  end
                end
              end
            end
          end
        end

        seeded_groups
      end

      # Incrementally folds a raw `HotOnly` delta `RecordBatch` (matching
      # `input_schema`) into the per-group state in $O(\Delta)$.
      # Does NOT release `delta_batch`.
      def fold_batch(delta_batch : Columnar::RecordBatch) : Int64
        rc = delta_batch.row_count
        return 0_i64 if rc <= 0

        sel = delta_batch.selection
        @mutex.synchronize do
          rc.times do |logical_r|
            r = sel ? sel[logical_r].to_i32 : logical_r
            key = extract_key(delta_batch, @group_col_indices, r)
            state = @groups[key] ||= GroupState.new(key, @agg_specs.size)

            @agg_specs.each_with_index do |spec, a_idx|
              cell = state.cells[a_idx]
              case spec.func
              when LiveAggFunc::CountAll
                cell.count += 1_i64
                cell.has_value = true
              when LiveAggFunc::Count
                col = delta_batch[@agg_col_indices[a_idx].not_nil!]
                unless col.null?(r)
                  cell.count += 1_i64
                  cell.has_value = true
                end
              when LiveAggFunc::Sum
                col = delta_batch[@agg_col_indices[a_idx].not_nil!]
                unless col.null?(r)
                  if @agg_out_types[a_idx].float?
                    cell.sum_f64 += read_f64(col, r)
                  else
                    cell.sum_i64 += read_i64(col, r)
                  end
                  cell.has_value = true
                end
              when LiveAggFunc::Min
                col = delta_batch[@agg_col_indices[a_idx].not_nil!]
                fold_min(cell, col, r, @agg_out_types[a_idx]) unless col.null?(r)
              when LiveAggFunc::Max
                col = delta_batch[@agg_col_indices[a_idx].not_nil!]
                fold_max(cell, col, r, @agg_out_types[a_idx]) unless col.null?(r)
              when LiveAggFunc::Avg
                col = delta_batch[@agg_col_indices[a_idx].not_nil!]
                unless col.null?(r)
                  cell.sum_f64 += read_f64(col, r)
                  cell.count += 1_i64
                  cell.has_value = true
                end
              end
            end
          end
        end

        @deltas_folded.add(rc.to_i64)
        @delta_batches_folded.add(1_i64)
        rc.to_i64
      end

      # Materializes the current per-group aggregate state into an off-GC
      # `RecordBatch` with `output_schema` in $O(\text{groups})$.
      # Caller owns the returned `RecordBatch` and must `#release` it.
      def snapshot_batch(pool : Columnar::MemoryPool = @pool) : Columnar::RecordBatch
        @mutex.synchronize do
          states = if @groups.empty? && @group_columns.empty?
                     # Global 0-key aggregate emits 1 row even when empty (COUNT=0, SUM/AVG/MIN/MAX=NULL)
                     [GroupState.new([] of KeyScalar, @agg_specs.size)]
                   else
                     @groups.values
                   end

          row_count = states.size
          cols = Array(Columnar::ColumnArray).new(@output_schema.size)
          begin
            # 1. Group key columns
            @group_col_indices.each_with_index do |src_idx, g_idx|
              dt = @input_schema[src_idx].data_type
              cols << build_key_column(states, g_idx, dt, pool)
            end

            # 2. Aggregate columns
            @agg_specs.each_with_index do |spec, a_idx|
              cols << build_agg_column(states, spec, a_idx, @agg_out_types[a_idx], pool)
            end

            Columnar::RecordBatch.new(@output_schema, cols, row_count)
          rescue ex
            cols.each(&.release)
            raise ex
          end
        end
      end

      # Attaches this incremental aggregator to a `HotOnly` delta `LiveStream`
      # (after seeding once from `snapshot_batches` or `snapshot_provider`),
      # folding incoming `Append`/`Data` delta batches in $O(\Delta)$ and emitting
      # debounced `FrameKind::Replace` frames on `debounce_interval`.
      def run(
        delta_stream : LiveStream,
        snapshot_batches : Array(Columnar::RecordBatch)? = nil,
        snapshot_provider : Proc(Array(Columnar::RecordBatch))? = nil,
        snapshot_count_column : String? = nil,
        partial_snapshot : Bool = false,
        table : String? = nil,
        shape : ResponseShape = ResponseShape::Table,
        capacity : Int32 = 16,
      ) : LiveStream
        cancel = CancellationToken.new
        on_close = -> do
          delta_stream.close
          nil
        end

        LiveStream.spawn(capacity, cancel, on_close: on_close) do |sender|
          begin
            next unless sender.send(LiveFrame.schema(@output_schema, shape: shape, table: table))

            # 1. Execute single initial pushed-down snapshot query (ONCE, never re-queried!)
            init_batches : Array(Columnar::RecordBatch)? = nil
            owns_init = false
            if sb = snapshot_batches
              init_batches = sb
            elsif prov = snapshot_provider
              init_batches = prov.call
              owns_init = true
            end

            if ib = init_batches
              begin
                if partial_snapshot
                  seed_from_partial_snapshot(ib)
                else
                  seed_from_snapshot(ib, count_column: snapshot_count_column)
                end
              ensure
                ib.each(&.release) if owns_init
              end

              init_out = snapshot_batch(@pool)
              @replace_frames_emitted.add(1_i64)
              next unless sender.send(LiveFrame.replace(init_out, table: table))
            end

            # 2. Fold incoming HotOnly delta Append batches in O(Delta) with debounced Replace emission
            dirty = false
            last_emit = Time.instant
            latest_wm : Int64? = nil

            loop do
              break if sender.cancelled?

              frame : LiveFrame? = if dirty
                                     elapsed = Time.instant - last_emit
                                     rem = @debounce_interval - elapsed
                                     if rem <= Time::Span::ZERO
                                       out_batch = snapshot_batch(@pool)
                                       @replace_frames_emitted.add(1_i64)
                                       dirty = false
                                       last_emit = Time.instant
                                       break unless sender.send(LiveFrame.replace(out_batch, table: table, watermark_ns: latest_wm))
                                       next
                                     end

                                     res = delta_stream.next_frame_with_timeout(rem)
                                     case res
                                     when :timeout
                                       out_batch = snapshot_batch(@pool)
                                       @replace_frames_emitted.add(1_i64)
                                       dirty = false
                                       last_emit = Time.instant
                                       break unless sender.send(LiveFrame.replace(out_batch, table: table, watermark_ns: latest_wm))
                                       next
                                     when nil
                                       nil
                                     when LiveFrame
                                       res
                                     end
                                   else
                                     delta_stream.next_frame
                                   end

              if frame.nil?
                # Delta stream ended: flush any pending dirty state cleanly
                if dirty && !sender.cancelled?
                  out_batch = snapshot_batch(@pool)
                  @replace_frames_emitted.add(1_i64)
                  dirty = false
                  sender.send(LiveFrame.replace(out_batch, table: table, watermark_ns: latest_wm))
                end
                break
              end

              case frame.kind
              when FrameKind::Append, FrameKind::Data
                if wm = frame.metadata.watermark_ns
                  latest_wm = wm
                end
                if b = frame.batch
                  begin
                    if fold_batch(b) > 0
                      dirty = true
                    end
                  ensure
                    frame.release
                  end
                else
                  frame.release
                end

                if dirty && (Time.instant - last_emit) >= @debounce_interval
                  out_batch = snapshot_batch(@pool)
                  @replace_frames_emitted.add(1_i64)
                  dirty = false
                  last_emit = Time.instant
                  break unless sender.send(LiveFrame.replace(out_batch, table: table, watermark_ns: latest_wm))
                end
              when FrameKind::Schema
                frame.release
              when FrameKind::Heartbeat, FrameKind::Warning
                if wm = frame.metadata.watermark_ns
                  latest_wm = wm
                end
                break unless sender.send(frame)
              when FrameKind::Complete
                if dirty && !sender.cancelled?
                  out_batch = snapshot_batch(@pool)
                  @replace_frames_emitted.add(1_i64)
                  dirty = false
                  break unless sender.send(LiveFrame.replace(out_batch, table: table, watermark_ns: latest_wm))
                end
                break unless sender.send(frame)
              else
                frame.release
              end
            end
          ensure
            delta_stream.close
          end
        end
      end

      private def infer_count_column_for(avg_spec : LiveAggSpec) : String?
        # Prefer COUNT(same_col), else fall back to COUNT(*)
        @agg_specs.each do |s|
          return s.alias_name if s.func.count? && s.input_column == avg_spec.input_column
        end
        @agg_specs.each do |s|
          return s.alias_name if s.func.count_all?
        end
        nil
      end

      private def extract_key(
        batch : Columnar::RecordBatch,
        indices : Array(Int32),
        r : Int32,
      ) : Array(KeyScalar)
        return [] of KeyScalar if indices.empty?
        Array(KeyScalar).new(indices.size) do |i|
          col = batch[indices[i]]
          if col.null?(r)
            nil
          else
            read_key_scalar(col, r)
          end
        end
      end

      private def read_key_scalar(col : Columnar::ColumnArray, r : Int32) : KeyScalar
        if col.is_a?(Columnar::ConstantArray)
          return read_key_scalar(col.value, 0)
        end
        case col
        when Columnar::Int64Array    then col.raw_value(r)
        when Columnar::Int32Array    then col.raw_value(r)
        when Columnar::Int16Array    then col.raw_value(r).to_i32
        when Columnar::Int8Array     then col.raw_value(r).to_i32
        when Columnar::UInt64Array   then col.raw_value(r)
        when Columnar::UInt32Array   then col.raw_value(r)
        when Columnar::UInt16Array   then col.raw_value(r).to_u32
        when Columnar::UInt8Array    then col.raw_value(r).to_u32
        when Columnar::Float64Array  then col.raw_value(r)
        when Columnar::Float32Array  then col.raw_value(r)
        when Columnar::Utf8ViewArray then String.new(col.raw_bytes(r))
        when Columnar::BooleanArray  then col.raw_value(r)
        else
          raise UnsupportedError.new("IncrementalLiveAggregator unsupported group key column #{col.class}")
        end
      end

      private def read_i64(col : Columnar::ColumnArray, r : Int32) : Int64
        if col.is_a?(Columnar::ConstantArray)
          return read_i64(col.value, 0)
        end
        case col
        when Columnar::Int64Array   then col.raw_value(r)
        when Columnar::Int32Array   then col.raw_value(r).to_i64
        when Columnar::Int16Array   then col.raw_value(r).to_i64
        when Columnar::Int8Array    then col.raw_value(r).to_i64
        when Columnar::UInt64Array  then col.raw_value(r).to_i64
        when Columnar::UInt32Array  then col.raw_value(r).to_i64
        when Columnar::UInt16Array  then col.raw_value(r).to_i64
        when Columnar::UInt8Array   then col.raw_value(r).to_i64
        when Columnar::Float64Array then col.raw_value(r).to_i64
        when Columnar::Float32Array then col.raw_value(r).to_i64
        else
          raise UnsupportedError.new("IncrementalLiveAggregator cannot read Int64 from #{col.class}")
        end
      end

      private def read_f64(col : Columnar::ColumnArray, r : Int32) : Float64
        if col.is_a?(Columnar::ConstantArray)
          return read_f64(col.value, 0)
        end
        case col
        when Columnar::Float64Array then col.raw_value(r)
        when Columnar::Float32Array then col.raw_value(r).to_f64
        when Columnar::Int64Array   then col.raw_value(r).to_f64
        when Columnar::Int32Array   then col.raw_value(r).to_f64
        when Columnar::Int16Array   then col.raw_value(r).to_f64
        when Columnar::Int8Array    then col.raw_value(r).to_f64
        when Columnar::UInt64Array  then col.raw_value(r).to_f64
        when Columnar::UInt32Array  then col.raw_value(r).to_f64
        when Columnar::UInt16Array  then col.raw_value(r).to_f64
        when Columnar::UInt8Array   then col.raw_value(r).to_f64
        else
          raise UnsupportedError.new("IncrementalLiveAggregator cannot read Float64 from #{col.class}")
        end
      end

      private def read_str(col : Columnar::ColumnArray, r : Int32) : String
        if col.is_a?(Columnar::ConstantArray)
          return read_str(col.value, 0)
        end
        String.new(col.as(Columnar::Utf8ViewArray).raw_bytes(r))
      end

      private def fold_min(cell : AggCell, col : Columnar::ColumnArray, r : Int32, dt : Columnar::DataType) : Nil
        if dt.kind.utf8_view?
          s = read_str(col, r)
          if !cell.has_value || (cur = cell.min_str).nil? || s < cur
            cell.min_str = s
            cell.has_value = true
          end
        elsif dt.float?
          v = read_f64(col, r)
          if !cell.has_value || v < cell.min_f64
            cell.min_f64 = v
            cell.has_value = true
          end
        else
          v = read_i64(col, r)
          if !cell.has_value || v < cell.min_i64
            cell.min_i64 = v
            cell.has_value = true
          end
        end
      end

      private def fold_max(cell : AggCell, col : Columnar::ColumnArray, r : Int32, dt : Columnar::DataType) : Nil
        if dt.kind.utf8_view?
          s = read_str(col, r)
          if !cell.has_value || (cur = cell.max_str).nil? || s > cur
            cell.max_str = s
            cell.has_value = true
          end
        elsif dt.float?
          v = read_f64(col, r)
          if !cell.has_value || v > cell.max_f64
            cell.max_f64 = v
            cell.has_value = true
          end
        else
          v = read_i64(col, r)
          if !cell.has_value || v > cell.max_i64
            cell.max_i64 = v
            cell.has_value = true
          end
        end
      end

      private def build_key_column(
        states : Array(GroupState),
        g_idx : Int32,
        dt : Columnar::DataType,
        pool : Columnar::MemoryPool,
      ) : Columnar::ColumnArray
        case dt.kind
        when .utf8_view?
          b = Columnar::Utf8ViewArrayBuilder.new(states.size, pool: pool)
          begin
            states.each do |st|
              v = st.key_values[g_idx]
              v.nil? ? b.append_null : b.append(v.as(String))
            end
            b.finish
          rescue ex
            b.release
            raise ex
          end
        when .int64?, .timestamp?, .duration?
          vals = states.map { |st| st.key_values[g_idx].as(Int64?) }
          Columnar::Int64Array.from_nullable(vals, pool: pool, data_type: dt)
        when .int32?, .date32?
          vals = states.map { |st| st.key_values[g_idx].as(Int32?) }
          Columnar::Int32Array.from_nullable(vals, pool: pool, data_type: dt)
        when .uint64?
          vals = states.map { |st| st.key_values[g_idx].as(UInt64?) }
          Columnar::UInt64Array.from_nullable(vals, pool: pool)
        when .uint32?
          vals = states.map { |st| st.key_values[g_idx].as(UInt32?) }
          Columnar::UInt32Array.from_nullable(vals, pool: pool)
        when .float64?
          vals = states.map { |st| st.key_values[g_idx].as(Float64?) }
          Columnar::Float64Array.from_nullable(vals, pool: pool)
        when .float32?
          vals = states.map { |st| st.key_values[g_idx].as(Float32?) }
          Columnar::Float32Array.from_nullable(vals, pool: pool)
        when .boolean?
          vals = states.map { |st| st.key_values[g_idx].as(Bool?) }
          Columnar::BooleanArray.from_nullable(vals, pool: pool)
        else
          raise UnsupportedError.new("IncrementalLiveAggregator unsupported output key type #{dt}")
        end
      end

      private def build_agg_column(
        states : Array(GroupState),
        spec : LiveAggSpec,
        a_idx : Int32,
        dt : Columnar::DataType,
        pool : Columnar::MemoryPool,
      ) : Columnar::ColumnArray
        case spec.func
        when LiveAggFunc::CountAll, LiveAggFunc::Count
          vals = states.map { |st| st.cells[a_idx].count }
          Columnar::Int64Array.from_values(vals, pool: pool)
        when LiveAggFunc::Sum
          if dt.float?
            vals = states.map { |st| st.cells[a_idx].has_value ? st.cells[a_idx].sum_f64 : nil }
            Columnar::Float64Array.from_nullable(vals, pool: pool)
          else
            vals = states.map { |st| st.cells[a_idx].has_value ? st.cells[a_idx].sum_i64 : nil }
            Columnar::Int64Array.from_nullable(vals, pool: pool)
          end
        when LiveAggFunc::Avg
          vals = states.map do |st|
            c = st.cells[a_idx]
            c.count > 0 ? (c.sum_f64 / c.count.to_f64) : nil
          end
          Columnar::Float64Array.from_nullable(vals, pool: pool)
        when LiveAggFunc::Min
          build_minmax_column(states, a_idx, dt, is_min: true, pool: pool)
        when LiveAggFunc::Max
          build_minmax_column(states, a_idx, dt, is_min: false, pool: pool)
        else
          raise UnsupportedError.new("Unsupported LiveAggFunc #{spec.func}")
        end
      end

      private def build_minmax_column(
        states : Array(GroupState),
        a_idx : Int32,
        dt : Columnar::DataType,
        is_min : Bool,
        pool : Columnar::MemoryPool,
      ) : Columnar::ColumnArray
        case dt.kind
        when .utf8_view?
          b = Columnar::Utf8ViewArrayBuilder.new(states.size, pool: pool)
          begin
            states.each do |st|
              c = st.cells[a_idx]
              v = is_min ? c.min_str : c.max_str
              (!c.has_value || v.nil?) ? b.append_null : b.append(v)
            end
            b.finish
          rescue ex
            b.release
            raise ex
          end
        when .float64?
          vals = states.map do |st|
            c = st.cells[a_idx]
            c.has_value ? (is_min ? c.min_f64 : c.max_f64) : nil
          end
          Columnar::Float64Array.from_nullable(vals, pool: pool)
        when .float32?
          vals = states.map do |st|
            c = st.cells[a_idx]
            c.has_value ? (is_min ? c.min_f64.to_f32 : c.max_f64.to_f32) : nil
          end
          Columnar::Float32Array.from_nullable(vals, pool: pool)
        when .int64?, .timestamp?, .duration?
          vals = states.map do |st|
            c = st.cells[a_idx]
            c.has_value ? (is_min ? c.min_i64 : c.max_i64) : nil
          end
          Columnar::Int64Array.from_nullable(vals, pool: pool, data_type: dt)
        when .int32?, .date32?
          vals = states.map do |st|
            c = st.cells[a_idx]
            c.has_value ? (is_min ? c.min_i64.to_i32 : c.max_i64.to_i32) : nil
          end
          Columnar::Int32Array.from_nullable(vals, pool: pool, data_type: dt)
        when .uint64?
          vals = states.map do |st|
            c = st.cells[a_idx]
            c.has_value ? (is_min ? c.min_i64.to_u64 : c.max_i64.to_u64) : nil
          end
          Columnar::UInt64Array.from_nullable(vals, pool: pool)
        when .uint32?
          vals = states.map do |st|
            c = st.cells[a_idx]
            c.has_value ? (is_min ? c.min_i64.to_u32 : c.max_i64.to_u32) : nil
          end
          Columnar::UInt32Array.from_nullable(vals, pool: pool)
        else
          vals = states.map do |st|
            c = st.cells[a_idx]
            c.has_value ? (is_min ? c.min_i64 : c.max_i64) : nil
          end
          Columnar::Int64Array.from_nullable(vals, pool: pool)
        end
      end
    end

    # Alias for changelog-driven incremental live aggregation.
    alias ChangelogLiveAggregator = IncrementalLiveAggregator
  end
end
