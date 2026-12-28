require "./stream"

module Colonnade
  module LiveFlight
    # Reactive UI delta event kinds for desktop and cross-platform clients.
    enum ViewDeltaKind
      Ready
      RowsAppended
      RowsExpired
      TableReplaced
      Heartbeat
      Warning
      Error
    end

    # Single incremental UI update emitted by a `ViewStrategy`.
    #
    # Ownership:
    # A `ViewDelta` owns its optional off-GC `@batch`. Call `#release` when the
    # UI consumer is finished applying the delta; `#release` is idempotent.
    #
    # ```
    # delta = Colonnade::LiveFlight::ViewDelta.new(
    #   kind: Colonnade::LiveFlight::ViewDeltaKind::Heartbeat,
    #   watermark_ns: 1_000_000_i64,
    # )
    # delta.release
    # ```
    class ViewDelta
      # Semantic UI event kind for this delta.
      getter kind : ViewDeltaKind
      # Optional logical table identifier for multi-table views.
      getter table : String?
      # Optional presentation shape carried on `ViewDeltaKind::Ready` deltas.
      getter shape : ResponseShape?
      # Optional Arrow schema associated with this delta.
      getter schema : Arrow::Schema?
      # Optional owned off-GC Arrow `RecordBatch` payload.
      getter batch : Arrow::RecordBatch?
      # Optional row identifier for appended, updated, or expired rows.
      getter row_id : Int64?
      # Optional event-time watermark in nanoseconds since the Unix epoch.
      getter watermark_ns : Int64?
      # Optional human-readable message for `Warning` or `Error` deltas.
      getter message : String?
      # Optional machine-readable warning code for `Warning` deltas.
      getter warning_code : String?

      @released = Atomic(Bool).new(false)

      # Creates a `ViewDelta` event with the given `kind` and optional payload fields.
      def initialize(
        @kind : ViewDeltaKind,
        @table : String? = nil,
        @shape : ResponseShape? = nil,
        @schema : Arrow::Schema? = nil,
        @batch : Arrow::RecordBatch? = nil,
        @row_id : Int64? = nil,
        @watermark_ns : Int64? = nil,
        @message : String? = nil,
        @warning_code : String? = nil,
      )
      end

      # Returns `true` if `#release` has already been called on this delta.
      def released? : Bool
        @released.get
      end

      # Deterministically releases any owned off-GC `RecordBatch`. Idempotent.
      def release : Nil
        return if @released.swap(true)
        @batch.try(&.release)
      end

      # Returns a new `ViewDelta` sharing any underlying off-GC batch buffers via `#retain`.
      def retain : ViewDelta
        raise Error.new("Cannot retain a released ViewDelta") if @released.get
        ViewDelta.new(
          kind: @kind,
          table: @table,
          shape: @shape,
          schema: @schema,
          batch: @batch.try(&.retain),
          row_id: @row_id,
          watermark_ns: @watermark_ns,
          message: @message,
          warning_code: @warning_code,
        )
      end
    end

    # Base strategy transforming a low-level `LiveStream` of `LiveFrame`s into a
    # reactive `Channel(ViewDelta | Nil)` tailored to a UI presentation model.
    #
    # ```
    # class CustomStrategy < Colonnade::LiveFlight::ViewStrategy
    #   def transform(stream : Colonnade::LiveFlight::LiveStream, capacity : Int32 = 16) : Channel(Colonnade::LiveFlight::ViewDelta | Nil)
    #     Colonnade::LiveFlight::TableViewStrategy.new.transform(stream, capacity)
    #   end
    # end
    # ```
    abstract class ViewStrategy
      # Spawns a transformation pipeline consuming `stream` and emitting UI
      # `ViewDelta` events onto a bounded channel of size `capacity`.
      abstract def transform(stream : LiveStream, capacity : Int32 = 16) : Channel(ViewDelta | Nil)
    end

    # Tabular UI strategy mapping `LiveFrame` events onto `ViewDelta` updates:
    # - `Schema`           -> `Ready`
    # - `Data` / `Append`  -> `RowsAppended`
    # - `Update`           -> `RowsAppended` (carrying `row_id`)
    # - `Expire`           -> `RowsExpired`
    # - `Replace`          -> `TableReplaced`
    # - `Heartbeat`        -> `Heartbeat`
    # - `Warning`          -> `Warning`
    # - `Complete`         -> absorbed (channel closes cleanly)
    #
    # ```
    # strategy = Colonnade::LiveFlight::TableViewStrategy.new
    # deltas = strategy.transform(live_stream)
    # while delta = deltas.receive?
    #   puts delta.kind
    #   delta.release
    # end
    # ```
    class TableViewStrategy < ViewStrategy
      # Consumes `stream` in a background fiber and emits tabular `ViewDelta`
      # updates onto a bounded channel of size `capacity`, closing `stream` and
      # releasing each consumed `LiveFrame` automatically.
      def transform(stream : LiveStream, capacity : Int32 = 16) : Channel(ViewDelta | Nil)
        out_ch = Channel(ViewDelta | Nil).new(capacity)

        spawn do
          begin
            while (frame = stream.next_frame)
              delta = begin
                map_frame(frame)
              ensure
                frame.release
              end

              next unless delta

              begin
                out_ch.send(delta)
              rescue Channel::ClosedError
                delta.release
                stream.close
                break
              end
            end
          rescue ex
            begin
              out_ch.send(
                ViewDelta.new(
                  kind: ViewDeltaKind::Error,
                  message: ex.message || ex.class.name,
                )
              )
            rescue Channel::ClosedError
            end
          ensure
            stream.close
            out_ch.close
          end
        end

        out_ch
      end

      private def map_frame(frame : LiveFrame) : ViewDelta?
        meta = frame.metadata

        case frame.kind
        when FrameKind::Schema
          ViewDelta.new(
            kind: ViewDeltaKind::Ready,
            table: meta.table,
            shape: meta.shape,
            schema: frame.schema,
          )
        when FrameKind::Data, FrameKind::Append
          ViewDelta.new(
            kind: ViewDeltaKind::RowsAppended,
            table: meta.table,
            schema: frame.schema || frame.batch.try(&.schema),
            batch: frame.batch.try(&.retain),
            row_id: meta.start_row_id,
            watermark_ns: meta.watermark_ns,
          )
        when FrameKind::Update
          ViewDelta.new(
            kind: ViewDeltaKind::RowsAppended,
            table: meta.table,
            schema: frame.schema || frame.batch.try(&.schema),
            batch: frame.batch.try(&.retain),
            row_id: meta.row_id,
            watermark_ns: meta.watermark_ns,
          )
        when FrameKind::Expire
          ViewDelta.new(
            kind: ViewDeltaKind::RowsExpired,
            table: meta.table,
            row_id: meta.row_id,
            watermark_ns: meta.watermark_ns,
          )
        when FrameKind::Replace
          ViewDelta.new(
            kind: ViewDeltaKind::TableReplaced,
            table: meta.table,
            schema: frame.schema || frame.batch.try(&.schema),
            batch: frame.batch.try(&.retain),
            watermark_ns: meta.watermark_ns,
          )
        when FrameKind::Heartbeat
          ViewDelta.new(
            kind: ViewDeltaKind::Heartbeat,
            table: meta.table,
            watermark_ns: meta.watermark_ns,
          )
        when FrameKind::Warning
          ViewDelta.new(
            kind: ViewDeltaKind::Warning,
            table: meta.table,
            message: meta.warning_message,
            warning_code: meta.warning_code,
          )
        when FrameKind::Complete
          nil
        end
      end
    end
  end
end
