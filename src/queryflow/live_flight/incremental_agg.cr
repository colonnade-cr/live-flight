require "sync"
require "./stream"

module QueryFlow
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
    #
    # ```
    # specs = [
    #   QueryFlow::LiveFlight::LiveAggSpec.count_all("total_rows"),
    #   QueryFlow::LiveFlight::LiveAggSpec.sum("bytes", "total_bytes"),
    #   QueryFlow::LiveFlight::LiveAggSpec.avg("latency_ms", "avg_latency"),
    # ]
    # ```
    struct LiveAggSpec
      # Aggregate function maintained for this column (`COUNT(*)`, `COUNT`, `SUM`, `MIN`, `MAX`, or `AVG`).
      getter func : LiveAggFunc
      # Name of the input column aggregated by `#func`, or `nil` for `LiveAggFunc::CountAll`.
      getter input_column : String?
      # Output column alias in `IncrementalLiveAggregator#output_schema`.
      getter alias_name : String
      # Explicit output Arrow data type override, or `nil` to infer from the input schema.
      getter output_type : Arrow::DataType?
      # Optional companion count column name used to seed `LiveAggFunc::Avg` from snapshot batches.
      getter snapshot_count_column : String?

      # Creates an aggregate column specification for `func` over `input_column`.
      def initialize(
        @func : LiveAggFunc,
        @input_column : String? = nil,
        alias_name : String? = nil,
        @output_type : Arrow::DataType? = nil,
        @snapshot_count_column : String? = nil,
      )
        @alias_name = alias_name || default_alias
      end

      # Builds a `COUNT(*)` aggregate specification outputting `Int64`.
      def self.count_all(alias_name : String = "count") : LiveAggSpec
        new(LiveAggFunc::CountAll, nil, alias_name, Arrow::DataType.int64)
      end

      # Builds a `COUNT(column)` non-null aggregate specification outputting `Int64`.
      def self.count(column : String, alias_name : String? = nil) : LiveAggSpec
        new(LiveAggFunc::Count, column, alias_name || "count(#{column})", Arrow::DataType.int64)
      end

      # Builds a `SUM(column)` aggregate specification.
      def self.sum(column : String, alias_name : String? = nil) : LiveAggSpec
        new(LiveAggFunc::Sum, column, alias_name || "sum(#{column})")
      end

      # Builds a `MIN(column)` aggregate specification.
      def self.min(column : String, alias_name : String? = nil) : LiveAggSpec
        new(LiveAggFunc::Min, column, alias_name || "min(#{column})")
      end

      # Builds a `MAX(column)` aggregate specification.
      def self.max(column : String, alias_name : String? = nil) : LiveAggSpec
        new(LiveAggFunc::Max, column, alias_name || "max(#{column})")
      end

      # Builds an `AVG(column)` aggregate specification outputting `Float64`,
      # optionally naming the `snapshot_count_column` used when seeding from snapshots.
      def self.avg(
        column : String,
        alias_name : String? = nil,
        snapshot_count_column : String? = nil,
      ) : LiveAggSpec
        new(
          LiveAggFunc::Avg,
          column,
          alias_name || "avg(#{column})",
          Arrow::DataType.float64,
          snapshot_count_column: snapshot_count_column,
        )
      end

      # Resolves the concrete output `Arrow::DataType` for this specification
      # against `input_schema`.
      def resolved_output_type(input_schema : Arrow::Schema) : Arrow::DataType
        if ot = @output_type
          return ot
        end
        case @func
        when LiveAggFunc::CountAll, LiveAggFunc::Count
          Arrow::DataType.int64
        when LiveAggFunc::Avg
          Arrow::DataType.float64
        when LiveAggFunc::Sum
          col_name = @input_column || raise ArgumentError.new("SUM requires input_column")
          dt = input_schema.field(col_name).data_type
          if dt.float?
            Arrow::DataType.float64
          elsif dt.kind.uint8? || dt.kind.uint16? || dt.kind.uint32? || dt.kind.uint64?
            Arrow::DataType.uint64
          else
            Arrow::DataType.int64
          end
        when LiveAggFunc::Min, LiveAggFunc::Max
          col_name = @input_column || raise ArgumentError.new("#{@func} requires input_column")
          input_schema.field(col_name).data_type
        else
          Arrow::DataType.float64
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
    # 2. Incrementally folds each incoming `HotOnly` delta `Append`, `Update`,
    #    and `Expire` frame in $O(\Delta)$ directly into the per-group state table.
    # 3. Materializes and emits debounced `FrameKind::Replace` frames in
    #    $O(\text{groups})$ on the configured `debounce_interval`.
    #
    # Thread-safe and off-GC leak-free.
    #
    # ```
    # specs = [
    #   QueryFlow::LiveFlight::LiveAggSpec.count_all("cnt"),
    #   QueryFlow::LiveFlight::LiveAggSpec.sum("value", "total"),
    # ]
    # agg = QueryFlow::LiveFlight::IncrementalLiveAggregator.new(
    #   input_schema,
    #   group_columns: ["service"],
    #   agg_specs: specs,
    #   debounce_interval: 100.milliseconds,
    # )
    # ```
    class IncrementalLiveAggregator
      # Canonicalized Float64 key wrapper so all `NaN` values coalesce into a
      # single group and `-0.0` equals `+0.0`.
      struct CanonicalFloat64
        # Canonicalized `Float64` scalar value (`-0.0` normalized to `0.0`).
        getter value : Float64

        # Wraps `v`, normalizing `-0.0` to `+0.0` and all `NaN` payloads to a single canonical `NaN`.
        def initialize(v : Float64)
          @value = v.nan? ? Float64::NAN : (v == 0.0 ? 0.0 : v)
        end

        # Returns the canonical IEEE-754 `UInt64` bit pattern used for equality and hashing.
        @[AlwaysInline]
        def bits : UInt64
          @value.nan? ? 0x7ff8_0000_0000_0000_u64 : @value.unsafe_as(UInt64)
        end

        # Compares two canonicalized `Float64` keys by their canonical bit representation.
        def ==(other : self) : Bool
          bits == other.bits
        end

        # Hashes the canonical IEEE-754 bit pattern into `hasher`.
        def hash(hasher)
          bits.hash(hasher)
        end
      end

      # Canonicalized Float32 key wrapper so all `NaN` values coalesce into a
      # single group and `-0.0f` equals `+0.0f`.
      struct CanonicalFloat32
        # Canonicalized `Float32` scalar value (`-0.0_f32` normalized to `0.0_f32`).
        getter value : Float32

        # Wraps `v`, normalizing `-0.0_f32` to `+0.0_f32` and all `NaN` payloads to a single canonical `NaN`.
        def initialize(v : Float32)
          @value = v.nan? ? Float32::NAN : (v == 0.0_f32 ? 0.0_f32 : v)
        end

        # Returns the canonical IEEE-754 `UInt32` bit pattern used for equality and hashing.
        @[AlwaysInline]
        def bits : UInt32
          @value.nan? ? 0x7fc0_0000_u32 : @value.unsafe_as(UInt32)
        end

        # Compares two canonicalized `Float32` keys by their canonical bit representation.
        def ==(other : self) : Bool
          bits == other.bits
        end

        # Hashes the canonical IEEE-754 bit pattern into `hasher`.
        def hash(hasher)
          bits.hash(hasher)
        end
      end

      # Scalar union representing a single group-by key value inside the state table.
      alias KeyScalar = Int64 | Int32 | Int16 | Int8 | UInt64 | UInt32 | UInt16 | UInt8 | CanonicalFloat64 | CanonicalFloat32 | String | Bool | Nil

      private alias AggVal = Int64 | UInt64 | Float64 | String | Nil

      private struct TrackedRow
        getter key : Array(KeyScalar)
        getter values : Array(AggVal)

        def initialize(@key : Array(KeyScalar), @values : Array(AggVal))
        end
      end

      private class AggCell
        property count : Int64 = 0_i64
        property sum_i64 : Int64 = 0_i64
        property sum_u64 : UInt64 = 0_u64
        property sum_f64 : Float64 = 0.0
        property min_i64 : Int64 = Int64::MAX
        property max_i64 : Int64 = Int64::MIN
        property min_u64 : UInt64 = UInt64::MAX
        property max_u64 : UInt64 = 0_u64
        property min_f64 : Float64 = Float64::INFINITY
        property max_f64 : Float64 = -Float64::INFINITY
        property min_str : String? = nil
        property max_str : String? = nil
        property has_value : Bool = false

        # Lazy multisets maintained for MIN/MAX cells to support exact retractions.
        property bag_i64 : Hash(Int64, Int64)? = nil
        property bag_u64 : Hash(UInt64, Int64)? = nil
        property bag_f64 : Hash(CanonicalFloat64, Int64)? = nil
        property bag_str : Hash(String, Int64)? = nil
      end

      private class GroupState
        getter key_values : Array(KeyScalar)
        getter cells : Array(AggCell)
        property row_count : Int64 = 0_i64

        def initialize(@key_values : Array(KeyScalar), num_aggs : Int32)
          @cells = Array(AggCell).new(num_aggs) { AggCell.new }
        end
      end

      # Schema of incoming raw delta batches folded via `#fold_batch` and `#retract_batch`.
      getter input_schema : Arrow::Schema
      # Names of grouping key columns from `#input_schema`.
      getter group_columns : Array(String)
      # Ordered list of incrementally maintained aggregate column specifications.
      getter agg_specs : Array(LiveAggSpec)
      # Schema of materialized `Replace` and `#snapshot_batch` output batches.
      getter output_schema : Arrow::Schema
      # Minimum interval between debounced `FrameKind::Replace` emissions in `#run`.
      getter debounce_interval : Time::Span
      # Arrow memory pool used to allocate materialized output batches.
      getter pool : Arrow::MemoryPool
      # Optional hard cap on distinct groups tracked before oldest-group eviction.
      getter max_groups : Int32?

      @mutex = Sync::Mutex.new
      @groups = {} of Array(KeyScalar) => GroupState
      @tracked_rows = {} of Int64 => TrackedRow
      @group_col_indices : Array(Int32)
      @agg_col_indices : Array(Int32?)
      @agg_out_types : Array(Arrow::DataType)
      @snapshot_runs = Atomic(Int64).new(0_i64)
      @deltas_folded = Atomic(Int64).new(0_i64)
      @delta_batches_folded = Atomic(Int64).new(0_i64)
      @replace_frames_emitted = Atomic(Int64).new(0_i64)
      @groups_evicted = Atomic(Int64).new(0_i64)

      # Creates a new `IncrementalLiveAggregator` for `input_schema`, grouping by
      # `group_columns` and maintaining `agg_specs`.
      def initialize(
        @input_schema : Arrow::Schema,
        @group_columns : Array(String),
        @agg_specs : Array(LiveAggSpec),
        @debounce_interval : Time::Span = 100.milliseconds,
        @pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        @max_groups : Int32? = nil,
      )
        if mg = @max_groups
          raise ArgumentError.new("max_groups must be >= 1, got #{mg}") if mg < 1
        end

        @group_col_indices = @group_columns.map { |name| @input_schema.index_of(name) }
        @agg_col_indices = @agg_specs.map do |spec|
          if col = spec.input_column
            @input_schema.index_of(col)
          else
            nil
          end
        end
        @agg_out_types = @agg_specs.map(&.resolved_output_type(@input_schema))

        out_fields = [] of Arrow::Field
        @group_col_indices.each do |idx|
          out_fields << @input_schema[idx]
        end
        @agg_specs.each_with_index do |spec, i|
          nullable = !(spec.func.count_all? || spec.func.count?)
          out_fields << Arrow::Field.new(spec.alias_name, @agg_out_types[i], nullable: nullable)
        end
        @output_schema = Arrow::Schema.new(out_fields)
      end

      # Total number of initial snapshot seed operations executed.
      def snapshot_runs : Int64
        @snapshot_runs.get
      end

      # Total number of individual delta rows folded or retracted.
      def deltas_folded : Int64
        @deltas_folded.get
      end

      # Total number of delta `RecordBatch` instances folded via `#fold_batch`.
      def delta_batches_folded : Int64
        @delta_batches_folded.get
      end

      # Total number of debounced `FrameKind::Replace` frames emitted by `#run`.
      def replace_frames_emitted : Int64
        @replace_frames_emitted.get
      end

      # Total number of groups evicted due to the `#max_groups` cap.
      def groups_evicted : Int64
        @groups_evicted.get
      end

      # Current number of distinct groups maintained in memory.
      def group_count : Int32
        @mutex.synchronize { @groups.size }
      end

      # Clears all accumulated group states and tracked row-ID mappings.
      def reset : Nil
        @mutex.synchronize do
          @groups.clear
          @tracked_rows.clear
        end
      end

      # Seeds running state from a single pushed-down aggregate snapshot result
      # whose columns match `group_columns` + `agg_specs` (i.e. `output_schema`,
      # or any schema containing the group columns and aggregate alias columns).
      #
      # For `AVG` specs, recovers exact `(sum, count)` using:
      # 1. `spec.snapshot_count_column` (if configured),
      # 2. the optional `count_column` parameter,
      # 3. a companion `COUNT(col)` or `COUNT(*)` spec in `agg_specs`.
      # Raises `ArgumentError` if an `AVG` spec has no available count column
      # (use `seed_from_partial_snapshot` or include a count column).
      #
      # Does NOT release the caller's batches.
      def seed_from_snapshot(
        batches : Enumerable(Arrow::RecordBatch),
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

            # Locate aggregate value columns & required companion count columns for AVG
            val_indices = @agg_specs.map { |spec| sch.index_of(spec.alias_name) }
            avg_count_indices = @agg_specs.map do |spec|
              if spec.func.avg?
                cname = spec.snapshot_count_column || count_column || infer_count_column_for(spec)
                cidx = cname ? sch.index_of?(cname) : nil
                unless cidx
                  raise ArgumentError.new(
                    "IncrementalLiveAggregator AVG('#{spec.alias_name}') requires a count column in snapshot " \
                    "(set snapshot_count_column, pass count_column:, include a companion COUNT spec, or use seed_from_partial_snapshot)"
                  )
                end
                cidx
              else
                nil
              end
            end

            batch.row_count.times do |logical_r|
              r = sel ? sel[logical_r].to_i32 : logical_r
              key = extract_key(batch, grp_indices, r)
              state = get_or_create_group(key)
              seeded_groups += 1_i64
              row_weight = 1_i64

              @agg_specs.each_with_index do |spec, a_idx|
                col = batch[val_indices[a_idx]]
                cell = state.cells[a_idx]
                next if col.null?(r)

                case spec.func
                when LiveAggFunc::CountAll, LiveAggFunc::Count
                  c = read_i64(col, r)
                  cell.count += c
                  cell.has_value = cell.count > 0_i64
                  row_weight = c if c > row_weight
                when LiveAggFunc::Sum
                  dt = @agg_out_types[a_idx]
                  if dt.float?
                    cell.sum_f64 += read_f64(col, r)
                  elsif unsigned_kind?(dt)
                    cell.sum_u64 += read_u64(col, r)
                  else
                    cell.sum_i64 += read_i64(col, r)
                  end
                  cell.count += 1_i64
                  cell.has_value = true
                when LiveAggFunc::Min
                  fold_min(cell, col, r, @agg_out_types[a_idx])
                when LiveAggFunc::Max
                  fold_max(cell, col, r, @agg_out_types[a_idx])
                when LiveAggFunc::Avg
                  avg_val = read_f64(col, r)
                  cidx = avg_count_indices[a_idx].not_nil!
                  ccol = batch[cidx]
                  cnt = ccol.null?(r) ? 0_i64 : read_i64(ccol, r)
                  if cnt > 0
                    cell.sum_f64 += avg_val * cnt.to_f64
                    cell.count += cnt
                    cell.has_value = true
                    row_weight = cnt if cnt > row_weight
                  end
                end
              end
              state.row_count += row_weight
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
      def seed_from_partial_snapshot(partial_batches : Enumerable(Arrow::RecordBatch)) : Int64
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
              state = get_or_create_group(key)
              seeded_groups += 1_i64
              row_weight = 1_i64

              col_cursor = grp_count
              @agg_specs.each_with_index do |spec, a_idx|
                cell = state.cells[a_idx]
                case spec.func
                when LiveAggFunc::CountAll, LiveAggFunc::Count
                  col = batch[col_cursor]
                  col_cursor += 1
                  unless col.null?(r)
                    c = read_i64(col, r)
                    cell.count += c
                    cell.has_value = cell.count > 0_i64
                    row_weight = c if c > row_weight
                  end
                when LiveAggFunc::Sum
                  col = batch[col_cursor]
                  col_cursor += 1
                  unless col.null?(r)
                    dt = @agg_out_types[a_idx]
                    if dt.float?
                      cell.sum_f64 += read_f64(col, r)
                    elsif unsigned_kind?(dt)
                      cell.sum_u64 += read_u64(col, r)
                    else
                      cell.sum_i64 += read_i64(col, r)
                    end
                    cell.count += 1_i64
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
                      row_weight = cnt if cnt > row_weight
                    end
                  end
                end
              end
              state.row_count += row_weight
            end
          end
        end

        seeded_groups
      end

      # Incrementally folds a raw `HotOnly` delta `RecordBatch` (matching
      # `input_schema`) into the per-group state in $O(\Delta)$.
      # When `start_row_id` is supplied, each row is tracked by `start_row_id + i`
      # so subsequent `Update` / `Expire` frames can retract it cleanly.
      # Does NOT release `delta_batch`.
      def fold_batch(
        delta_batch : Arrow::RecordBatch,
        start_row_id : Int64? = nil,
      ) : Int64
        rc = delta_batch.row_count
        return 0_i64 if rc <= 0

        sel = delta_batch.selection
        @mutex.synchronize do
          rc.times do |logical_r|
            r = sel ? sel[logical_r].to_i32 : logical_r
            key = extract_key(delta_batch, @group_col_indices, r)
            row_vals = extract_row_agg_values(delta_batch, r)

            if rid_base = start_row_id
              rid = rid_base + logical_r.to_i64
              if old = @tracked_rows.delete(rid)
                retract_tracked_unlocked(old)
              end
              @tracked_rows[rid] = TrackedRow.new(key, row_vals)
            end

            state = get_or_create_group(key)
            add_row_values(state, row_vals)
          end
        end

        @deltas_folded.add(rc.to_i64)
        @delta_batches_folded.add(1_i64)
        rc.to_i64
      end

      # Retracts every row in `delta_batch` (matching `input_schema`) from its
      # group's aggregate state, removing groups whose row count reaches zero.
      # Does NOT release `delta_batch`.
      def retract_batch(delta_batch : Arrow::RecordBatch) : Int64
        rc = delta_batch.row_count
        return 0_i64 if rc <= 0

        sel = delta_batch.selection
        retracted = 0_i64
        @mutex.synchronize do
          rc.times do |logical_r|
            r = sel ? sel[logical_r].to_i32 : logical_r
            key = extract_key(delta_batch, @group_col_indices, r)
            if state = @groups[key]?
              row_vals = extract_row_agg_values(delta_batch, r)
              retract_row_values(state, row_vals)
              if state.row_count <= 0_i64
                @groups.delete(key)
              end
              retracted += 1_i64
            end
          end
        end

        @deltas_folded.add(retracted)
        retracted
      end

      # Applies a `FrameKind::Expire` retraction for a previously tracked `row_id`.
      # Returns `true` if `row_id` was found and retracted, `false` otherwise.
      def apply_expire(row_id : Int64) : Bool
        found = @mutex.synchronize do
          if old = @tracked_rows.delete(row_id)
            retract_tracked_unlocked(old)
            true
          else
            false
          end
        end
        @deltas_folded.add(1_i64) if found
        found
      end

      # Applies a `FrameKind::Update` frame: retracts previously tracked row(s)
      # starting at `row_id` (if present) and folds the updated row(s) in `batch`.
      # Does NOT release `batch`.
      def apply_update(row_id : Int64?, batch : Arrow::RecordBatch) : Int64
        fold_batch(batch, start_row_id: row_id)
      end

      # Materializes the current per-group aggregate state into an off-GC
      # `RecordBatch` with `output_schema` in $O(\text{groups})$.
      # Caller owns the returned `RecordBatch` and must `#release` it.
      def snapshot_batch(pool : Arrow::MemoryPool = @pool) : Arrow::RecordBatch
        @mutex.synchronize do
          states = if @groups.empty? && @group_columns.empty?
                     # Global 0-key aggregate emits 1 row even when empty (COUNT=0, SUM/AVG/MIN/MAX=NULL)
                     [GroupState.new([] of KeyScalar, @agg_specs.size)]
                   else
                     @groups.values
                   end

          row_count = states.size
          cols = Array(Arrow::ColumnArray).new(@output_schema.size)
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

            Arrow::RecordBatch.new(@output_schema, cols, row_count)
          rescue ex
            cols.each(&.release)
            raise ex
          end
        end
      end

      # Attaches this incremental aggregator to a `HotOnly` delta `LiveStream`
      # (after seeding once from `snapshot_batches` or `snapshot_provider`),
      # folding incoming `Append`/`Data`/`Update`/`Expire` frames in $O(\Delta)$
      # and emitting debounced `FrameKind::Replace` frames on `debounce_interval`.
      def run(
        delta_stream : LiveStream,
        snapshot_batches : Array(Arrow::RecordBatch)? = nil,
        snapshot_provider : Proc(Array(Arrow::RecordBatch))? = nil,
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
            init_batches : Array(Arrow::RecordBatch)? = nil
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

            # 2. Fold incoming HotOnly delta frames in O(Delta) with debounced Replace emission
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
                start_rid = frame.metadata.start_row_id
                if b = frame.batch
                  begin
                    if fold_batch(b, start_row_id: start_rid) > 0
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
              when FrameKind::Update
                if wm = frame.metadata.watermark_ns
                  latest_wm = wm
                end
                rid = frame.metadata.row_id
                if b = frame.batch
                  begin
                    if apply_update(rid, b) > 0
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
              when FrameKind::Expire
                if wm = frame.metadata.watermark_ns
                  latest_wm = wm
                end
                rid = frame.metadata.row_id
                frame.release
                if rid && apply_expire(rid)
                  dirty = true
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

      private def get_or_create_group(key : Array(KeyScalar)) : GroupState
        if existing = @groups[key]?
          return existing
        end

        if cap = @max_groups
          while @groups.size >= cap
            evicted_key = @groups.first_key
            @groups.delete(evicted_key)
            unless @tracked_rows.empty?
              @tracked_rows.reject! { |_, tr| tr.key == evicted_key }
            end
            @groups_evicted.add(1_i64)
          end
        end

        state = GroupState.new(key, @agg_specs.size)
        @groups[key] = state
        state
      end

      private def retract_tracked_unlocked(old : TrackedRow) : Nil
        if state = @groups[old.key]?
          retract_row_values(state, old.values)
          if state.row_count <= 0_i64
            @groups.delete(old.key)
          end
        end
      end

      private def extract_row_agg_values(batch : Arrow::RecordBatch, r : Int32) : Array(AggVal)
        Array(AggVal).new(@agg_specs.size) do |a_idx|
          spec = @agg_specs[a_idx]
          case spec.func
          when LiveAggFunc::CountAll
            1_i64.as(AggVal)
          when LiveAggFunc::Count
            col = batch[@agg_col_indices[a_idx].not_nil!]
            col.null?(r) ? nil : 1_i64.as(AggVal)
          when LiveAggFunc::Sum
            col = batch[@agg_col_indices[a_idx].not_nil!]
            if col.null?(r)
              nil
            else
              dt = @agg_out_types[a_idx]
              if dt.float?
                read_f64(col, r).as(AggVal)
              elsif unsigned_kind?(dt)
                read_u64(col, r).as(AggVal)
              else
                read_i64(col, r).as(AggVal)
              end
            end
          when LiveAggFunc::Min, LiveAggFunc::Max
            col = batch[@agg_col_indices[a_idx].not_nil!]
            if col.null?(r)
              nil
            else
              dt = @agg_out_types[a_idx]
              if dt.kind.utf8_view?
                read_str(col, r).as(AggVal)
              elsif dt.float?
                read_f64(col, r).as(AggVal)
              elsif unsigned_kind?(dt)
                read_u64(col, r).as(AggVal)
              else
                read_i64(col, r).as(AggVal)
              end
            end
          when LiveAggFunc::Avg
            col = batch[@agg_col_indices[a_idx].not_nil!]
            col.null?(r) ? nil : read_f64(col, r).as(AggVal)
          else
            nil
          end
        end
      end

      private def add_row_values(state : GroupState, row_vals : Array(AggVal)) : Nil
        state.row_count += 1_i64
        @agg_specs.each_with_index do |spec, a_idx|
          cell = state.cells[a_idx]
          v = row_vals[a_idx]
          case spec.func
          when LiveAggFunc::CountAll
            cell.count += 1_i64
            cell.has_value = true
          when LiveAggFunc::Count
            unless v.nil?
              cell.count += 1_i64
              cell.has_value = true
            end
          when LiveAggFunc::Sum
            unless v.nil?
              dt = @agg_out_types[a_idx]
              if dt.float?
                cell.sum_f64 += v.as(Float64)
              elsif unsigned_kind?(dt)
                cell.sum_u64 += v.as(UInt64)
              else
                cell.sum_i64 += v.as(Int64)
              end
              cell.count += 1_i64
              cell.has_value = true
            end
          when LiveAggFunc::Min
            fold_min_val(cell, v, @agg_out_types[a_idx]) unless v.nil?
          when LiveAggFunc::Max
            fold_max_val(cell, v, @agg_out_types[a_idx]) unless v.nil?
          when LiveAggFunc::Avg
            unless v.nil?
              cell.sum_f64 += v.as(Float64)
              cell.count += 1_i64
              cell.has_value = true
            end
          end
        end
      end

      private def retract_row_values(state : GroupState, row_vals : Array(AggVal)) : Nil
        state.row_count -= 1_i64 if state.row_count > 0_i64
        @agg_specs.each_with_index do |spec, a_idx|
          cell = state.cells[a_idx]
          v = row_vals[a_idx]
          case spec.func
          when LiveAggFunc::CountAll
            cell.count = cell.count > 0_i64 ? cell.count - 1_i64 : 0_i64
            cell.has_value = cell.count > 0_i64
          when LiveAggFunc::Count
            unless v.nil?
              cell.count = cell.count > 0_i64 ? cell.count - 1_i64 : 0_i64
              cell.has_value = cell.count > 0_i64
            end
          when LiveAggFunc::Sum
            unless v.nil?
              dt = @agg_out_types[a_idx]
              cell.count = cell.count > 0_i64 ? cell.count - 1_i64 : 0_i64
              if dt.float?
                cell.sum_f64 = cell.count == 0_i64 ? 0.0 : cell.sum_f64 - v.as(Float64)
              elsif unsigned_kind?(dt)
                uv = v.as(UInt64)
                cell.sum_u64 = cell.sum_u64 >= uv ? cell.sum_u64 - uv : 0_u64
              else
                cell.sum_i64 = cell.count == 0_i64 ? 0_i64 : cell.sum_i64 - v.as(Int64)
              end
              cell.has_value = cell.count > 0_i64
            end
          when LiveAggFunc::Min
            retract_minmax_val(cell, v, @agg_out_types[a_idx], is_min: true) unless v.nil?
          when LiveAggFunc::Max
            retract_minmax_val(cell, v, @agg_out_types[a_idx], is_min: false) unless v.nil?
          when LiveAggFunc::Avg
            unless v.nil?
              cell.count = cell.count > 0_i64 ? cell.count - 1_i64 : 0_i64
              if cell.count == 0_i64
                cell.sum_f64 = 0.0
                cell.has_value = false
              else
                cell.sum_f64 -= v.as(Float64)
              end
            end
          end
        end
      end

      @[AlwaysInline]
      private def unsigned_kind?(dt : Arrow::DataType) : Bool
        dt.kind.uint8? || dt.kind.uint16? || dt.kind.uint32? || dt.kind.uint64?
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
        batch : Arrow::RecordBatch,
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

      private def read_key_scalar(col : Arrow::ColumnArray, r : Int32) : KeyScalar
        if col.is_a?(Arrow::ConstantArray)
          return read_key_scalar(col.value, 0)
        end
        case col
        when Arrow::Int64Array    then col.raw_value(r)
        when Arrow::Int32Array    then col.raw_value(r)
        when Arrow::Int16Array    then col.raw_value(r)
        when Arrow::Int8Array     then col.raw_value(r)
        when Arrow::UInt64Array   then col.raw_value(r)
        when Arrow::UInt32Array   then col.raw_value(r)
        when Arrow::UInt16Array   then col.raw_value(r)
        when Arrow::UInt8Array    then col.raw_value(r)
        when Arrow::Float64Array  then CanonicalFloat64.new(col.raw_value(r))
        when Arrow::Float32Array  then CanonicalFloat32.new(col.raw_value(r))
        when Arrow::Utf8ViewArray then String.new(col.raw_bytes(r))
        when Arrow::BooleanArray  then col.raw_value(r)
        else
          raise UnsupportedError.new("IncrementalLiveAggregator unsupported group key column #{col.class}")
        end
      end

      private def read_i64(col : Arrow::ColumnArray, r : Int32) : Int64
        if col.is_a?(Arrow::ConstantArray)
          return read_i64(col.value, 0)
        end
        case col
        when Arrow::Int64Array   then col.raw_value(r)
        when Arrow::Int32Array   then col.raw_value(r).to_i64
        when Arrow::Int16Array   then col.raw_value(r).to_i64
        when Arrow::Int8Array    then col.raw_value(r).to_i64
        when Arrow::UInt64Array  then col.raw_value(r).to_i64
        when Arrow::UInt32Array  then col.raw_value(r).to_i64
        when Arrow::UInt16Array  then col.raw_value(r).to_i64
        when Arrow::UInt8Array   then col.raw_value(r).to_i64
        when Arrow::Float64Array then col.raw_value(r).to_i64
        when Arrow::Float32Array then col.raw_value(r).to_i64
        else
          raise UnsupportedError.new("IncrementalLiveAggregator cannot read Int64 from #{col.class}")
        end
      end

      private def read_u64(col : Arrow::ColumnArray, r : Int32) : UInt64
        if col.is_a?(Arrow::ConstantArray)
          return read_u64(col.value, 0)
        end
        case col
        when Arrow::UInt64Array  then col.raw_value(r)
        when Arrow::UInt32Array  then col.raw_value(r).to_u64
        when Arrow::UInt16Array  then col.raw_value(r).to_u64
        when Arrow::UInt8Array   then col.raw_value(r).to_u64
        when Arrow::Int64Array   then col.raw_value(r).to_u64
        when Arrow::Int32Array   then col.raw_value(r).to_u64
        when Arrow::Int16Array   then col.raw_value(r).to_u64
        when Arrow::Int8Array    then col.raw_value(r).to_u64
        when Arrow::Float64Array then col.raw_value(r).to_u64
        when Arrow::Float32Array then col.raw_value(r).to_u64
        else
          raise UnsupportedError.new("IncrementalLiveAggregator cannot read UInt64 from #{col.class}")
        end
      end

      private def read_f64(col : Arrow::ColumnArray, r : Int32) : Float64
        if col.is_a?(Arrow::ConstantArray)
          return read_f64(col.value, 0)
        end
        case col
        when Arrow::Float64Array then col.raw_value(r)
        when Arrow::Float32Array then col.raw_value(r).to_f64
        when Arrow::Int64Array   then col.raw_value(r).to_f64
        when Arrow::Int32Array   then col.raw_value(r).to_f64
        when Arrow::Int16Array   then col.raw_value(r).to_f64
        when Arrow::Int8Array    then col.raw_value(r).to_f64
        when Arrow::UInt64Array  then col.raw_value(r).to_f64
        when Arrow::UInt32Array  then col.raw_value(r).to_f64
        when Arrow::UInt16Array  then col.raw_value(r).to_f64
        when Arrow::UInt8Array   then col.raw_value(r).to_f64
        else
          raise UnsupportedError.new("IncrementalLiveAggregator cannot read Float64 from #{col.class}")
        end
      end

      private def read_str(col : Arrow::ColumnArray, r : Int32) : String
        if col.is_a?(Arrow::ConstantArray)
          return read_str(col.value, 0)
        end
        String.new(col.as(Arrow::Utf8ViewArray).raw_bytes(r))
      end

      private def fold_min(cell : AggCell, col : Arrow::ColumnArray, r : Int32, dt : Arrow::DataType) : Nil
        val : AggVal = if dt.kind.utf8_view?
          read_str(col, r)
        elsif dt.float?
          read_f64(col, r)
        elsif unsigned_kind?(dt)
          read_u64(col, r)
        else
          read_i64(col, r)
        end
        fold_min_val(cell, val, dt)
      end

      private def fold_max(cell : AggCell, col : Arrow::ColumnArray, r : Int32, dt : Arrow::DataType) : Nil
        val : AggVal = if dt.kind.utf8_view?
          read_str(col, r)
        elsif dt.float?
          read_f64(col, r)
        elsif unsigned_kind?(dt)
          read_u64(col, r)
        else
          read_i64(col, r)
        end
        fold_max_val(cell, val, dt)
      end

      private def fold_min_val(cell : AggCell, val : AggVal, dt : Arrow::DataType) : Nil
        if dt.kind.utf8_view?
          s = val.as(String)
          bag = cell.bag_str ||= {} of String => Int64
          bag[s] = (bag[s]? || 0_i64) + 1_i64
          if !cell.has_value || (cur = cell.min_str).nil? || s < cur
            cell.min_str = s
            cell.has_value = true
          end
        elsif dt.float?
          v = val.as(Float64)
          bag = cell.bag_f64 ||= {} of CanonicalFloat64 => Int64
          cf = CanonicalFloat64.new(v)
          bag[cf] = (bag[cf]? || 0_i64) + 1_i64
          if !cell.has_value || v < cell.min_f64
            cell.min_f64 = v
            cell.has_value = true
          end
        elsif unsigned_kind?(dt)
          v = val.as(UInt64)
          bag = cell.bag_u64 ||= {} of UInt64 => Int64
          bag[v] = (bag[v]? || 0_i64) + 1_i64
          if !cell.has_value || v < cell.min_u64
            cell.min_u64 = v
            cell.has_value = true
          end
        else
          v = val.as(Int64)
          bag = cell.bag_i64 ||= {} of Int64 => Int64
          bag[v] = (bag[v]? || 0_i64) + 1_i64
          if !cell.has_value || v < cell.min_i64
            cell.min_i64 = v
            cell.has_value = true
          end
        end
      end

      private def fold_max_val(cell : AggCell, val : AggVal, dt : Arrow::DataType) : Nil
        if dt.kind.utf8_view?
          s = val.as(String)
          bag = cell.bag_str ||= {} of String => Int64
          bag[s] = (bag[s]? || 0_i64) + 1_i64
          if !cell.has_value || (cur = cell.max_str).nil? || s > cur
            cell.max_str = s
            cell.has_value = true
          end
        elsif dt.float?
          v = val.as(Float64)
          bag = cell.bag_f64 ||= {} of CanonicalFloat64 => Int64
          cf = CanonicalFloat64.new(v)
          bag[cf] = (bag[cf]? || 0_i64) + 1_i64
          if !cell.has_value || v > cell.max_f64
            cell.max_f64 = v
            cell.has_value = true
          end
        elsif unsigned_kind?(dt)
          v = val.as(UInt64)
          bag = cell.bag_u64 ||= {} of UInt64 => Int64
          bag[v] = (bag[v]? || 0_i64) + 1_i64
          if !cell.has_value || v > cell.max_u64
            cell.max_u64 = v
            cell.has_value = true
          end
        else
          v = val.as(Int64)
          bag = cell.bag_i64 ||= {} of Int64 => Int64
          bag[v] = (bag[v]? || 0_i64) + 1_i64
          if !cell.has_value || v > cell.max_i64
            cell.max_i64 = v
            cell.has_value = true
          end
        end
      end

      private def retract_minmax_val(cell : AggCell, val : AggVal, dt : Arrow::DataType, is_min : Bool) : Nil
        if dt.kind.utf8_view?
          bag = cell.bag_str
          return unless bag
          s = val.as(String)
          if c = bag[s]?
            if c <= 1_i64
              bag.delete(s)
            else
              bag[s] = c - 1_i64
            end
          end
          if bag.empty?
            cell.has_value = false
            cell.min_str = nil
            cell.max_str = nil
          elsif is_min && cell.min_str == s && !bag.has_key?(s)
            best_s : String? = nil
            bag.each_key { |k| best_s = k if best_s.nil? || k < best_s }
            cell.min_str = best_s
          elsif !is_min && cell.max_str == s && !bag.has_key?(s)
            best_s2 : String? = nil
            bag.each_key { |k| best_s2 = k if best_s2.nil? || k > best_s2 }
            cell.max_str = best_s2
          end
        elsif dt.float?
          bag = cell.bag_f64
          return unless bag
          v = val.as(Float64)
          cf = CanonicalFloat64.new(v)
          if c = bag[cf]?
            if c <= 1_i64
              bag.delete(cf)
            else
              bag[cf] = c - 1_i64
            end
          end
          if bag.empty?
            cell.has_value = false
            cell.min_f64 = Float64::INFINITY
            cell.max_f64 = -Float64::INFINITY
          elsif is_min && !bag.has_key?(cf)
            best_f = Float64::INFINITY
            bag.each_key { |k| best_f = k.value if k.value < best_f }
            cell.min_f64 = best_f
          elsif !is_min && !bag.has_key?(cf)
            best_f2 = -Float64::INFINITY
            bag.each_key { |k| best_f2 = k.value if k.value > best_f2 }
            cell.max_f64 = best_f2
          end
        elsif unsigned_kind?(dt)
          bag = cell.bag_u64
          return unless bag
          v = val.as(UInt64)
          if c = bag[v]?
            if c <= 1_i64
              bag.delete(v)
            else
              bag[v] = c - 1_i64
            end
          end
          if bag.empty?
            cell.has_value = false
            cell.min_u64 = UInt64::MAX
            cell.max_u64 = 0_u64
          elsif is_min && cell.min_u64 == v && !bag.has_key?(v)
            best_u = UInt64::MAX
            bag.each_key { |k| best_u = k if k < best_u }
            cell.min_u64 = best_u
          elsif !is_min && cell.max_u64 == v && !bag.has_key?(v)
            best_u2 = 0_u64
            bag.each_key { |k| best_u2 = k if k > best_u2 }
            cell.max_u64 = best_u2
          end
        else
          bag = cell.bag_i64
          return unless bag
          v = val.as(Int64)
          if c = bag[v]?
            if c <= 1_i64
              bag.delete(v)
            else
              bag[v] = c - 1_i64
            end
          end
          if bag.empty?
            cell.has_value = false
            cell.min_i64 = Int64::MAX
            cell.max_i64 = Int64::MIN
          elsif is_min && cell.min_i64 == v && !bag.has_key?(v)
            best_i = Int64::MAX
            bag.each_key { |k| best_i = k if k < best_i }
            cell.min_i64 = best_i
          elsif !is_min && cell.max_i64 == v && !bag.has_key?(v)
            best_i2 = Int64::MIN
            bag.each_key { |k| best_i2 = k if k > best_i2 }
            cell.max_i64 = best_i2
          end
        end
      end

      private def build_key_column(
        states : Array(GroupState),
        g_idx : Int32,
        dt : Arrow::DataType,
        pool : Arrow::MemoryPool,
      ) : Arrow::ColumnArray
        case dt.kind
        when .utf8_view?
          b = Arrow::Utf8ViewArrayBuilder.new(states.size, pool: pool)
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
          Arrow::Int64Array.from_nullable(vals, pool: pool, data_type: dt)
        when .int32?, .date32?
          vals = states.map { |st| st.key_values[g_idx].as(Int32?) }
          Arrow::Int32Array.from_nullable(vals, pool: pool, data_type: dt)
        when .int16?
          vals = states.map { |st| st.key_values[g_idx].as(Int16?) }
          Arrow::Int16Array.from_nullable(vals, pool: pool)
        when .int8?
          vals = states.map { |st| st.key_values[g_idx].as(Int8?) }
          Arrow::Int8Array.from_nullable(vals, pool: pool)
        when .uint64?
          vals = states.map { |st| st.key_values[g_idx].as(UInt64?) }
          Arrow::UInt64Array.from_nullable(vals, pool: pool)
        when .uint32?
          vals = states.map { |st| st.key_values[g_idx].as(UInt32?) }
          Arrow::UInt32Array.from_nullable(vals, pool: pool)
        when .uint16?
          vals = states.map { |st| st.key_values[g_idx].as(UInt16?) }
          Arrow::UInt16Array.from_nullable(vals, pool: pool)
        when .uint8?
          vals = states.map { |st| st.key_values[g_idx].as(UInt8?) }
          Arrow::UInt8Array.from_nullable(vals, pool: pool)
        when .float64?
          vals = states.map do |st|
            v = st.key_values[g_idx]
            v.nil? ? nil : v.as(CanonicalFloat64).value
          end
          Arrow::Float64Array.from_nullable(vals, pool: pool)
        when .float32?
          vals = states.map do |st|
            v = st.key_values[g_idx]
            v.nil? ? nil : v.as(CanonicalFloat32).value
          end
          Arrow::Float32Array.from_nullable(vals, pool: pool)
        when .boolean?
          vals = states.map { |st| st.key_values[g_idx].as(Bool?) }
          Arrow::BooleanArray.from_nullable(vals, pool: pool)
        else
          raise UnsupportedError.new("IncrementalLiveAggregator unsupported output key type #{dt}")
        end
      end

      private def build_agg_column(
        states : Array(GroupState),
        spec : LiveAggSpec,
        a_idx : Int32,
        dt : Arrow::DataType,
        pool : Arrow::MemoryPool,
      ) : Arrow::ColumnArray
        case spec.func
        when LiveAggFunc::CountAll, LiveAggFunc::Count
          vals = states.map { |st| st.cells[a_idx].count }
          Arrow::Int64Array.from_values(vals, pool: pool)
        when LiveAggFunc::Sum
          if dt.float?
            vals = states.map { |st| st.cells[a_idx].has_value ? st.cells[a_idx].sum_f64 : nil }
            Arrow::Float64Array.from_nullable(vals, pool: pool)
          elsif unsigned_kind?(dt)
            vals = states.map { |st| st.cells[a_idx].has_value ? st.cells[a_idx].sum_u64 : nil }
            Arrow::UInt64Array.from_nullable(vals, pool: pool)
          else
            vals = states.map { |st| st.cells[a_idx].has_value ? st.cells[a_idx].sum_i64 : nil }
            Arrow::Int64Array.from_nullable(vals, pool: pool)
          end
        when LiveAggFunc::Avg
          vals = states.map do |st|
            c = st.cells[a_idx]
            c.count > 0 ? (c.sum_f64 / c.count.to_f64) : nil
          end
          Arrow::Float64Array.from_nullable(vals, pool: pool)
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
        dt : Arrow::DataType,
        is_min : Bool,
        pool : Arrow::MemoryPool,
      ) : Arrow::ColumnArray
        case dt.kind
        when .utf8_view?
          b = Arrow::Utf8ViewArrayBuilder.new(states.size, pool: pool)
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
          Arrow::Float64Array.from_nullable(vals, pool: pool)
        when .float32?
          vals = states.map do |st|
            c = st.cells[a_idx]
            c.has_value ? (is_min ? c.min_f64.to_f32 : c.max_f64.to_f32) : nil
          end
          Arrow::Float32Array.from_nullable(vals, pool: pool)
        when .int64?, .timestamp?, .duration?
          vals = states.map do |st|
            c = st.cells[a_idx]
            c.has_value ? (is_min ? c.min_i64 : c.max_i64) : nil
          end
          Arrow::Int64Array.from_nullable(vals, pool: pool, data_type: dt)
        when .int32?, .date32?
          vals = states.map do |st|
            c = st.cells[a_idx]
            c.has_value ? (is_min ? c.min_i64.to_i32 : c.max_i64.to_i32) : nil
          end
          Arrow::Int32Array.from_nullable(vals, pool: pool, data_type: dt)
        when .int16?
          vals = states.map do |st|
            c = st.cells[a_idx]
            c.has_value ? (is_min ? c.min_i64.to_i16 : c.max_i64.to_i16) : nil
          end
          Arrow::Int16Array.from_nullable(vals, pool: pool)
        when .int8?
          vals = states.map do |st|
            c = st.cells[a_idx]
            c.has_value ? (is_min ? c.min_i64.to_i8 : c.max_i64.to_i8) : nil
          end
          Arrow::Int8Array.from_nullable(vals, pool: pool)
        when .uint64?
          vals = states.map do |st|
            c = st.cells[a_idx]
            c.has_value ? (is_min ? c.min_u64 : c.max_u64) : nil
          end
          Arrow::UInt64Array.from_nullable(vals, pool: pool)
        when .uint32?
          vals = states.map do |st|
            c = st.cells[a_idx]
            c.has_value ? (is_min ? c.min_u64.to_u32 : c.max_u64.to_u32) : nil
          end
          Arrow::UInt32Array.from_nullable(vals, pool: pool)
        when .uint16?
          vals = states.map do |st|
            c = st.cells[a_idx]
            c.has_value ? (is_min ? c.min_u64.to_u16 : c.max_u64.to_u16) : nil
          end
          Arrow::UInt16Array.from_nullable(vals, pool: pool)
        when .uint8?
          vals = states.map do |st|
            c = st.cells[a_idx]
            c.has_value ? (is_min ? c.min_u64.to_u8 : c.max_u64.to_u8) : nil
          end
          Arrow::UInt8Array.from_nullable(vals, pool: pool)
        else
          vals = states.map do |st|
            c = st.cells[a_idx]
            c.has_value ? (is_min ? c.min_i64 : c.max_i64) : nil
          end
          Arrow::Int64Array.from_nullable(vals, pool: pool)
        end
      end
    end

    # Alias for changelog-driven incremental live aggregation.
    alias ChangelogLiveAggregator = IncrementalLiveAggregator
  end
end
