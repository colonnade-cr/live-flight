require "sync"
require "wait_group"
require "./frame"

module QueryFlow
  module LiveFlight
    # Thread-safe single-slot pending warning shared between `LiveStreamSender`
    # and `LiveStream` so a non-blocking publisher (e.g. `ResumableLiveHub`) can
    # flag a lagged subscriber without stalling on a full channel.
    class PendingWarningSlot
      @mutex = Sync::Mutex.new
      @warning_code : String? = nil
      @warning_message : String? = nil

      # Records a pending out-of-band warning (`code`, `message`), returning
      # `true` if no warning was already pending in the slot.
      def flag(code : String, message : String) : Bool
        @mutex.synchronize do
          first = @warning_code.nil?
          @warning_code = code
          @warning_message = message
          first
        end
      end

      # Atomically takes and clears any pending `{code, message}` warning,
      # returning `nil` if the slot is empty.
      def take : {String, String}?
        @mutex.synchronize do
          if code = @warning_code
            msg = @warning_message || ""
            @warning_code = nil
            @warning_message = nil
            {code, msg}
          else
            nil
          end
        end
      end
    end

    # Producer-side handle for pushing `LiveFrame`s into a bounded `LiveStream`
    # channel with automatic backpressure and leak-free early cancellation.
    #
    # ```
    # sender, stream = QueryFlow::LiveFlight::LiveStream.pipe(capacity: 8)
    # sender.send(QueryFlow::LiveFlight::LiveFrame.heartbeat(1_000_i64))
    # sender.finish
    # stream.each(&.release)
    # ```
    class LiveStreamSender
      # Underlying bounded channel shared with the consumer `LiveStream`.
      getter channel : Channel(LiveFrame | Nil)
      # Cooperative cancellation token signaled when the consumer closes early.
      getter cancellation : CancellationToken

      @finished = Atomic(Bool).new(false)
      @pending_warning : PendingWarningSlot?

      # Creates a sender wrapping `channel`, cooperative `cancellation`, and optional `pending_warning` slot.
      def initialize(
        @channel : Channel(LiveFrame | Nil),
        @cancellation : CancellationToken = CancellationToken.new,
        @pending_warning : PendingWarningSlot? = nil,
      )
      end

      # Returns `true` if the downstream consumer has requested cancellation.
      @[AlwaysInline]
      def cancelled? : Bool
        @cancellation.cancelled?
      end

      # Returns `true` if `#finish` has already been called.
      @[AlwaysInline]
      def finished? : Bool
        @finished.get
      end

      # Flags an out-of-band warning (such as `"slow_consumer"`) for delivery
      # on the consumer's next read without blocking on a full channel.
      def flag_warning(code : String, message : String) : Bool
        if slot = @pending_warning
          slot.flag(code, message)
        else
          false
        end
      end

      # Sends `frame` downstream, blocking if the bounded channel is full.
      # If the stream was cancelled or closed, deterministically releases
      # `frame` and returns `false`.
      def send(frame : LiveFrame) : Bool
        if @cancellation.cancelled? || @finished.get
          frame.release
          return false
        end

        begin
          @channel.send(frame)
          true
        rescue Channel::ClosedError
          frame.release
          false
        end
      end

      # Non-blocking send returning `:sent`, `:full`, or `:closed`.
      # Deterministically releases `frame` if it cannot be queued immediately.
      def try_send(frame : LiveFrame) : Symbol
        if @cancellation.cancelled? || @finished.get
          frame.release
          return :closed
        end

        begin
          select
          when @channel.send(frame)
            :sent
          else
            frame.release
            :full
          end
        rescue Channel::ClosedError
          frame.release
          :closed
        end
      end

      # Cleanly terminates the stream. Idempotent.
      def finish : Nil
        return if @finished.swap(true)
        @channel.close
      end
    end

    # Bounded channel-backed pull stream of `LiveFrame`s with cooperative
    # `CancellationToken` and zero-leak cleanup on `#close`.
    #
    # ```
    # stream = QueryFlow::LiveFlight::LiveStream.spawn(capacity: 4) do |sender|
    #   sender.send(QueryFlow::LiveFlight::LiveFrame.heartbeat(1_000_i64))
    #   sender.send(QueryFlow::LiveFlight::LiveFrame.complete)
    # end
    # stream.each do |frame|
    #   puts frame.kind
    #   frame.release
    # end
    # ```
    class LiveStream
      # Cooperative cancellation token triggered when `#close` is called.
      getter cancellation : CancellationToken

      @channel : Channel(LiveFrame | Nil)
      @closed = Atomic(Bool).new(false)
      @on_close : Proc(Nil)?
      @pending_warning : PendingWarningSlot?

      # Creates a `LiveStream` pulling frames from `channel` with optional
      # `cancellation`, `on_close` hook, and `pending_warning` slot.
      def initialize(
        @channel : Channel(LiveFrame | Nil),
        @cancellation : CancellationToken = CancellationToken.new,
        @on_close : Proc(Nil)? = nil,
        @pending_warning : PendingWarningSlot? = nil,
      )
      end

      # Creates a connected `{LiveStreamSender, LiveStream}` pair backed by a
      # bounded `Channel(LiveFrame | Nil)`.
      def self.pipe(
        capacity : Int32 = 16,
        cancellation : CancellationToken = CancellationToken.new,
        on_close : Proc(Nil)? = nil,
      ) : {LiveStreamSender, LiveStream}
        ch = Channel(LiveFrame | Nil).new(capacity)
        warn_slot = PendingWarningSlot.new
        sender = LiveStreamSender.new(ch, cancellation, warn_slot)
        stream = new(ch, cancellation, on_close, warn_slot)
        {sender, stream}
      end

      # Spawns a background producer fiber feeding a new bounded `LiveStream`.
      def self.spawn(
        capacity : Int32 = 16,
        cancellation : CancellationToken = CancellationToken.new,
        on_close : Proc(Nil)? = nil,
        &producer : LiveStreamSender -> Nil
      ) : LiveStream
        sender, stream = pipe(capacity, cancellation, on_close)
        ::spawn do
          begin
            producer.call(sender)
          ensure
            sender.finish
          end
        end
        stream
      end

      # Creates a finite `LiveStream` preloaded with `frames`.
      def self.from_frames(frames : Array(LiveFrame), capacity : Int32? = nil) : LiveStream
        cap = capacity || Math.max(frames.size, 1)
        if frames.size <= cap
          sender, stream = pipe(cap)
          frames.each do |frame|
            break unless sender.send(frame)
          end
          sender.finish
          stream
        else
          spawn(cap) do |sender|
            frames.each do |frame|
              unless sender.send(frame)
                # Release any remaining frames that were not sent.
                next
              end
            end
          end
        end
      end

      # Returns `true` if `#close` has been called or the stream reached EOF.
      @[AlwaysInline]
      def closed? : Bool
        @closed.get
      end

      # Returns `true` if `#cancellation` has been triggered.
      @[AlwaysInline]
      def cancelled? : Bool
        @cancellation.cancelled?
      end

      # Pulls the next `LiveFrame`, or `nil` when the stream has ended or closed.
      def next_frame : LiveFrame?
        return nil if @closed.get

        if warn = @pending_warning.try(&.take)
          return LiveFrame.warning(warn[0], warn[1])
        end

        frame = @channel.receive?
        if frame.nil?
          @closed.set(true)
          return nil
        end

        frame
      end

      # Iterates lazily over every `LiveFrame` in this stream, automatically releasing
      # each frame after the block finishes its iteration and closing the stream on exit
      # (normal, `break`, or exception).
      def each_frame(& : LiveFrame ->) : Nil
        while frame = next_frame
          begin
            yield frame
          ensure
            frame.release
          end
        end
      ensure
        close
      end

      # Pulls the next `LiveFrame`, waiting at most `timeout_span`.
      # Returns `:timeout` if the deadline elapses before a frame arrives.
      def next_frame_with_timeout(timeout_span : Time::Span) : LiveFrame | Symbol | Nil
        return nil if @closed.get

        if warn = @pending_warning.try(&.take)
          return LiveFrame.warning(warn[0], warn[1])
        end

        if timeout_span <= Time::Span.zero
          select
          when frame = @channel.receive?
            if frame.nil?
              @closed.set(true)
              return nil
            end
            return frame
          else
            return :timeout
          end
        end

        select
        when frame = @channel.receive?
          if frame.nil?
            @closed.set(true)
            return nil
          end
          frame
        when timeout(timeout_span)
          :timeout
        end
      end

      # Iterates over every frame until end-of-stream, always closing on exit.
      # Caller owns each yielded `LiveFrame` and must `#release` it when finished.
      def each(&block : LiveFrame ->) : Nil
        begin
          while (frame = next_frame)
            yield frame
          end
        ensure
          close
        end
      end

      # Collects all remaining frames into an `Array(LiveFrame)`.
      # Releases collected frames if an exception interrupts iteration.
      def collect_frames : Array(LiveFrame)
        out = [] of LiveFrame
        begin
          each { |frame| out << frame }
          out
        rescue ex
          out.each(&.release)
          raise ex
        end
      end

      # Cancels upstream producers, closes the channel, and deterministically
      # releases all buffered `LiveFrame`s. Idempotent.
      def close : Nil
        return if @closed.swap(true)

        @cancellation.cancel
        @channel.close
        loop do
          begin
            queued = @channel.receive
            queued.try(&.release)
          rescue Channel::ClosedError
            break
          end
        end

        @on_close.try(&.call)
        Fiber.yield
      end
    end

    # Lightweight background timer fiber that periodically emits
    # `FrameKind::Heartbeat` frames carrying the latest watermark until
    # explicitly stopped or the target `LiveStreamSender` is cancelled/closed.
    #
    # ```
    # sender, stream = QueryFlow::LiveFlight::LiveStream.pipe
    # emitter = QueryFlow::LiveFlight::HeartbeatEmitter.new(
    #   sender,
    #   interval: 500.milliseconds,
    #   initial_watermark_ns: 1_000_i64,
    # ).start
    # emitter.update_watermark(2_000_i64)
    # emitter.stop
    # sender.finish
    # stream.close
    # ```
    class HeartbeatEmitter
      # Interval between consecutive emitted heartbeat frames.
      getter interval : Time::Span
      # Optional logical table name tagged on emitted heartbeat frames.
      getter table : String?

      @sender : LiveStreamSender
      @watermark_ns : Atomic(Int64)
      @watermark_provider : Proc(Int64)?
      @started = Atomic(Bool).new(false)
      @stopped = Atomic(Bool).new(false)
      @stop_ch = Channel(Nil).new(1)
      @done_ch = Channel(Nil).new(1)

      # Creates a `HeartbeatEmitter` targeting `sender` at the given `interval`.
      #
      # Supply `watermark_provider` to compute watermarks dynamically on each tick,
      # or call `#update_watermark` to advance `initial_watermark_ns` manually.
      def initialize(
        @sender : LiveStreamSender,
        @interval : Time::Span = 1.second,
        initial_watermark_ns : Int64 = 0_i64,
        @table : String? = nil,
        @watermark_provider : Proc(Int64)? = nil,
      )
        @watermark_ns = Atomic(Int64).new(initial_watermark_ns)
      end

      # Atomically updates the watermark reported by subsequent heartbeat ticks.
      def update_watermark(watermark_ns : Int64) : Nil
        @watermark_ns.set(watermark_ns)
      end

      # Returns the current watermark value in nanoseconds, invoking the
      # configured watermark provider if present.
      def current_watermark_ns : Int64
        if provider = @watermark_provider
          provider.call
        else
          @watermark_ns.get
        end
      end

      # Spawns the background heartbeat timer fiber and returns `self`. Idempotent.
      def start : self
        return self if @started.swap(true)

        spawn do
          begin
            loop do
              break if @stopped.get || @sender.cancelled? || @sender.finished?

              select
              when @stop_ch.receive?
                break
              when timeout(@interval)
                break if @stopped.get || @sender.cancelled? || @sender.finished?
                frame = LiveFrame.heartbeat(current_watermark_ns, table: @table)
                break unless @sender.send(frame)
              end
            end
          ensure
            @done_ch.close
          end
        end
        self
      end

      # Stops the heartbeat fiber and waits for it to exit cleanly. Idempotent.
      def stop : Nil
        return if @stopped.swap(true)
        @stop_ch.close
        @done_ch.receive? if @started.get
      end

      # Returns `true` if `#stop` has been called on this emitter.
      def stopped? : Bool
        @stopped.get
      end
    end

    # Concurrently multiplexes multiple `LiveStream` legs into a single unified
    # `LiveStream`, deduplicating `Schema` frames per table and combining
    # terminal `Complete` statistics for bounded queries.
    #
    # ```
    # leg1 = QueryFlow::LiveFlight::LiveStream.from_frames([
    #   QueryFlow::LiveFlight::LiveFrame.complete(QueryFlow::LiveFlight::QueryStats.new(rows_returned: 10_i64)),
    # ])
    # leg2 = QueryFlow::LiveFlight::LiveStream.from_frames([
    #   QueryFlow::LiveFlight::LiveFrame.complete(QueryFlow::LiveFlight::QueryStats.new(rows_returned: 20_i64)),
    # ])
    # merged = QueryFlow::LiveFlight::StreamMultiplexer.merge_legs([leg1, leg2], live: false)
    # merged.each(&.release)
    # ```
    module StreamMultiplexer
      extend self

      # Merges all input `legs` concurrently into one bounded `LiveStream`.
      #
      # - Deduplicates `FrameKind::Schema` frames per table.
      # - Aligns `FrameKind::Heartbeat` watermarks across active legs (emitting
      #   the monotonic minimum watermark once all active legs report).
      # - When `live` is `false`, aggregates `FrameKind::Complete` statistics from
      #   all legs and emits a single combined `Complete` frame once every leg finishes.
      def merge_legs(
        legs : Array(LiveStream),
        live : Bool = false,
        capacity : Int32 = 16,
      ) : LiveStream
        out_cancel = CancellationToken.new
        all_done = Channel(Nil).new(1)

        if legs.empty?
          sender, stream = LiveStream.pipe(capacity, out_cancel)
          unless live
            sender.send(LiveFrame.complete(QueryStats.new))
          end
          sender.finish
          all_done.close
          return stream
        end

        on_close = -> do
          legs.each(&.close)
          all_done.receive?
          nil
        end

        out_sender, out_stream = LiveStream.pipe(capacity, out_cancel, on_close: on_close)

        schema_mutex = Sync::Mutex.new
        seen_schemas = Set(String?).new

        stats_mutex = Sync::Mutex.new
        total_rows = 0_i64
        total_warnings = 0_i64
        total_rows_scanned = 0_i64
        total_bytes_read = 0_i64
        max_exec_us = 0_i64

        wm_mutex = Sync::Mutex.new
        leg_watermarks = Array(Int64?).new(legs.size, nil)
        leg_active = Array(Bool).new(legs.size, true)
        last_emitted_wm : Int64? = nil

        leg_wg = WaitGroup.new(legs.size)

        legs.each_with_index do |leg, leg_idx|
          spawn do
            begin
              while (frame = leg.next_frame)
                if out_cancel.cancelled?
                  frame.release
                  break
                end

                case frame.kind
                when FrameKind::Schema
                  should_emit = schema_mutex.synchronize do
                    if seen_schemas.includes?(frame.table)
                      false
                    else
                      seen_schemas.add(frame.table)
                      true
                    end
                  end
                  if should_emit
                    break unless out_sender.send(frame)
                  else
                    frame.release
                  end
                when FrameKind::Heartbeat
                  hb_wm = frame.metadata.watermark_ns
                  hb_table = frame.table
                  hb_seq = frame.seq_id
                  frame.release

                  if hb_wm
                    emit_wm : Int64? = wm_mutex.synchronize do
                      prev_leg = leg_watermarks[leg_idx]
                      if prev_leg.nil? || hb_wm > prev_leg
                        leg_watermarks[leg_idx] = hb_wm
                      end

                      all_reported = true
                      min_wm = Int64::MAX
                      has_active = false
                      leg_active.each_with_index do |active, i|
                        next unless active
                        has_active = true
                        if lw = leg_watermarks[i]
                          min_wm = lw if lw < min_wm
                        else
                          all_reported = false
                          break
                        end
                      end

                      if has_active && all_reported
                        aligned = if prev = last_emitted_wm
                                    min_wm > prev ? min_wm : prev
                                  else
                                    min_wm
                                  end
                        last_emitted_wm = aligned
                        aligned
                      else
                        nil
                      end
                    end

                    if aligned_wm = emit_wm
                      break unless out_sender.send(LiveFrame.heartbeat(aligned_wm, table: hb_table, seq_id: hb_seq))
                    end
                  end
                when FrameKind::Complete
                  if stats = frame.metadata.stats
                    stats_mutex.synchronize do
                      total_rows += stats.rows_returned
                      total_warnings += stats.warning_count
                      total_rows_scanned += stats.rows_scanned
                      total_bytes_read += stats.bytes_read
                      if stats.execution_time_us > max_exec_us
                        max_exec_us = stats.execution_time_us
                      end
                    end
                  end
                  frame.release
                else
                  if wm = frame.metadata.watermark_ns
                    wm_mutex.synchronize do
                      prev_leg = leg_watermarks[leg_idx]
                      if prev_leg.nil? || wm > prev_leg
                        leg_watermarks[leg_idx] = wm
                      end
                    end
                  end
                  break unless out_sender.send(frame)
                end
              end
            rescue ex
              unless out_cancel.cancelled?
                stats_mutex.synchronize { total_warnings += 1_i64 }
                out_sender.send(LiveFrame.warning("leg_error", ex.message || ex.class.name))
              end
            ensure
              leg.close
              # Mark leg inactive and advance global watermark if remaining active legs can now progress.
              advanced_wm : Int64? = wm_mutex.synchronize do
                leg_active[leg_idx] = false
                all_reported = true
                min_wm = Int64::MAX
                has_active = false
                leg_active.each_with_index do |active, i|
                  next unless active
                  has_active = true
                  if lw = leg_watermarks[i]
                    min_wm = lw if lw < min_wm
                  else
                    all_reported = false
                    break
                  end
                end
                if has_active && all_reported
                  prev = last_emitted_wm
                  if prev.nil? || min_wm > prev
                    last_emitted_wm = min_wm
                    min_wm
                  else
                    nil
                  end
                else
                  nil
                end
              end
              if (awm = advanced_wm) && !out_cancel.cancelled?
                out_sender.send(LiveFrame.heartbeat(awm))
              end
              leg_wg.done
            end
          end
        end

        spawn do
          begin
            leg_wg.wait
            if !live && !out_cancel.cancelled?
              combined = stats_mutex.synchronize do
                QueryStats.new(
                  rows_returned: total_rows,
                  execution_time_us: max_exec_us,
                  warning_count: total_warnings,
                  rows_scanned: total_rows_scanned,
                  bytes_read: total_bytes_read,
                )
              end
              out_sender.send(LiveFrame.complete(combined))
            end
          ensure
            out_sender.finish
            all_done.close
          end
        end

        out_stream
      end
    end

    # Thread-safe bounded ring-buffer replay log storing retained `LiveFrame`s
    # tagged with monotonically increasing `seq_id : UInt64` cursors so clients
    # can reconnect after network blips or deploys via `resume_from_seq` without
    # missing updates.
    #
    # Ownership:
    # - `#append(frame)` assigns the next `seq_id` on `frame`, retains a copy
    #   inside the ring buffer, evicts and deterministically `#release`s the
    #   oldest frame when capacity is exceeded, and returns the assigned `seq_id`.
    # - `#replay_from(seq)` returns newly retained `LiveFrame`s owned by caller.
    # - `#close` / `#clear` deterministically `#release`s every buffered frame.
    #
    # ```
    # buf = QueryFlow::LiveFlight::LiveReplayBuffer.new(capacity: 128)
    # f = QueryFlow::LiveFlight::LiveFrame.heartbeat(1_000_i64)
    # seq = buf.append(f)
    # f.release
    #
    # frames, gap = buf.replay_from(seq - 1)
    # frames.each(&.release)
    # buf.close
    # ```
    class LiveReplayBuffer
      # Maximum number of retained `LiveFrame`s stored in the ring buffer before eviction.
      getter capacity : Int32

      @mutex = Sync::RWLock.new
      @ring : Deque(LiveFrame)
      @latest_schemas = {} of String? => LiveFrame
      @next_seq : UInt64 = 1_u64
      @evicted_count : UInt64 = 0_u64
      @closed = Atomic(Bool).new(false)

      # Creates a replay ring buffer holding at most `capacity` frames (must be `>= 1`).
      def initialize(@capacity : Int32 = 1024)
        raise ArgumentError.new("LiveReplayBuffer capacity must be >= 1") if @capacity < 1
        @ring = Deque(LiveFrame).new(@capacity)
      end

      # Returns the number of frames currently buffered in the ring.
      def size : Int32
        @mutex.read { @ring.size }
      end

      # Returns the most recently assigned `seq_id`, or `0_u64` if no frame has been appended.
      def latest_seq_id : UInt64
        @mutex.read { @next_seq > 1_u64 ? @next_seq - 1_u64 : 0_u64 }
      end

      # Returns the oldest `seq_id` still retained in the buffer, or `nil` when empty.
      def oldest_seq_id : UInt64?
        @mutex.read { @ring.first?.try(&.seq_id) }
      end

      # Returns retained copies of the latest cached `Schema` frame per table.
      def latest_schemas : Array(LiveFrame)
        @mutex.read do
          result = [] of LiveFrame
          begin
            @latest_schemas.each_value { |sf| result << sf.retain }
            result
          rescue ex
            result.each(&.release)
            raise ex
          end
        end
      end

      # Assigns a monotonic `seq_id` to `frame` (unless already assigned and
      # strictly advancing), retains a copy in the ring buffer, evicts & releases
      # the oldest frame if full, and returns the assigned `seq_id`.
      def append(frame : LiveFrame) : UInt64
        raise Error.new("LiveReplayBuffer is closed") if @closed.get
        evicted : LiveFrame? = nil
        replaced_schema : LiveFrame? = nil
        assigned = @mutex.write do
          seq = @next_seq
          @next_seq += 1_u64
          frame.assign_seq_id(seq)
          copy = frame.retain

          if frame.kind.schema?
            replaced_schema = @latest_schemas[frame.table]?
            @latest_schemas[frame.table] = frame.retain
          end

          if @ring.size >= @capacity
            evicted = @ring.shift
            @evicted_count += 1_u64
          end
          @ring.push(copy)
          seq
        end
        evicted.try(&.release)
        replaced_schema.try(&.release)
        assigned
      end

      # Returns `{frames, gap_detected}` containing retained copies of all buffered
      # frames with `seq_id > resume_from_seq`. `gap_detected` is `true` when
      # frames newer than `resume_from_seq` were already evicted from the ring buffer.
      def replay_from(resume_from_seq : UInt64) : {Array(LiveFrame), Bool}
        frames, gap, schemas = replay_from_with_schemas(resume_from_seq, include_schemas: false)
        schemas.each(&.release)
        {frames, gap}
      end

      private def replay_from_with_schemas(
        resume_from_seq : UInt64,
        include_schemas : Bool = true,
      ) : {Array(LiveFrame), Bool, Array(LiveFrame)}
        @mutex.read do
          oldest = @ring.first?.try(&.seq_id)
          gap = if oldest
                  @evicted_count > 0_u64 && resume_from_seq < oldest && (oldest - resume_from_seq) > 1_u64
                else
                  false
                end

          result = [] of LiveFrame
          schemas = [] of LiveFrame
          begin
            if gap && include_schemas
              @latest_schemas.each_value { |sf| schemas << sf.retain }
            end
            @ring.each do |f|
              if (s = f.seq_id) && s > resume_from_seq
                result << f.retain
              end
            end
            {result, gap, schemas}
          rescue ex
            result.each(&.release)
            schemas.each(&.release)
            raise ex
          end
        end
      end

      # Builds a `LiveStream` replaying buffered frames after `resume_from_seq`
      # (emitting a `Warning("replay_gap", ...)` plus cached latest `Schema`
      # frames if frames were evicted) and then seamlessly forwarding any live
      # frames from `live_tail` with `seq_id` strictly greater than the last
      # replayed cursor.
      def replay_stream(
        resume_from_seq : UInt64? = nil,
        live_tail : LiveStream? = nil,
        capacity : Int32 = 16,
      ) : LiveStream
        cursor = resume_from_seq || 0_u64
        replayed, gap, gap_schemas = replay_from_with_schemas(cursor, include_schemas: true)
        cancel = CancellationToken.new
        on_close = -> do
          live_tail.try(&.close)
          nil
        end

        LiveStream.spawn(capacity, cancel, on_close: on_close) do |sender|
          last_sent = cursor
          sent_schema_seqs = Set(UInt64).new
          begin
            if gap
              unless sender.send(LiveFrame.warning(
                       "replay_gap",
                       "Requested resume_from_seq=#{cursor} predates oldest buffered seq_id=#{oldest_seq_id}"
                     ))
                next
              end

              gap_cancelled = false
              gap_schemas.each_with_index do |sframe, sidx|
                if ss = sframe.seq_id
                  sent_schema_seqs.add(ss)
                end
                unless sender.send(sframe)
                  ((sidx + 1)...gap_schemas.size).each { |j| gap_schemas[j].release }
                  gap_cancelled = true
                  break
                end
              end
              gap_schemas.clear
              next if gap_cancelled
            end

            replayed.each_with_index do |frame, idx|
              if frame.kind.schema? && (ss = frame.seq_id) && sent_schema_seqs.includes?(ss)
                last_sent = ss if ss > last_sent
                frame.release
                next
              end
              if (s = frame.seq_id) && s > last_sent
                last_sent = s
              end
              unless sender.send(frame)
                ((idx + 1)...replayed.size).each { |j| replayed[j].release }
                break
              end
            end
            replayed.clear

            if tail = live_tail
              while (frame = tail.next_frame)
                if (s = frame.seq_id) && s <= last_sent
                  frame.release
                  next
                end
                if s = frame.seq_id
                  last_sent = s
                end
                break unless sender.send(frame)
              end
            end
          ensure
            gap_schemas.each(&.release)
            replayed.each(&.release)
            live_tail.try(&.close)
          end
        end
      end

      # Evicts and deterministically releases all buffered frames and cached schemas.
      def clear : Nil
        frames, schemas = @mutex.write do
          list = @ring.to_a
          @ring.clear
          slist = @latest_schemas.values
          @latest_schemas.clear
          {list, slist}
        end
        frames.each(&.release)
        schemas.each(&.release)
      end

      # Permanently closes this replay buffer and releases all buffered frames. Idempotent.
      def close : Nil
        return if @closed.swap(true)
        clear
      end
    end

    # Multi-subscriber live publisher backed by a `LiveReplayBuffer` so clients
    # can connect fresh or reconnect with `resume_from_seq : UInt64?` and
    # receive missed frames seamlessly followed by live updates.
    #
    # ```
    # hub = QueryFlow::LiveFlight::ResumableLiveHub.new(replay_capacity: 256)
    # seq = hub.publish(QueryFlow::LiveFlight::LiveFrame.heartbeat(1_000_i64))
    # stream = hub.subscribe(resume_from_seq: seq - 1)
    # if frame = stream.next_frame
    #   frame.release
    # end
    # stream.close
    # hub.close
    # ```
    class ResumableLiveHub
      # Underlying bounded `LiveReplayBuffer` storing recent published frames.
      getter replay_buffer : LiveReplayBuffer

      @mutex = Sync::RWLock.new
      @subscribers = {} of UInt64 => LiveStreamSender
      @next_sub_id = Atomic(UInt64).new(0_u64)
      @dropped_frames = Atomic(UInt64).new(0_u64)
      @closed = Atomic(Bool).new(false)

      # Creates a new `ResumableLiveHub` with a replay buffer of `replay_capacity` frames.
      def initialize(replay_capacity : Int32 = 1024)
        @replay_buffer = LiveReplayBuffer.new(replay_capacity)
      end

      # Total number of subscriber deliveries dropped due to slow consumers.
      def dropped_frames : UInt64
        @dropped_frames.get
      end

      # Publishes `frame` to the replay buffer (assigning monotonic `seq_id`) and
      # fans retained copies out to all active subscribers without blocking on
      # slow consumers. Lagged subscribers whose channels are full are flagged
      # with `Warning("slow_consumer", ...)` to resync via `resume_from_seq`.
      # Takes ownership of `frame`.
      def publish(frame : LiveFrame) : UInt64
        if @closed.get
          frame.release
          raise Error.new("ResumableLiveHub is closed")
        end

        seq = @replay_buffer.append(frame)
        subs = @mutex.read { @subscribers.to_a }
        dead_ids = [] of UInt64

        begin
          subs.each do |sub_id, sender|
            copy = frame.retain
            case sender.try_send(copy)
            when :sent
              # Delivered immediately without stalling publisher.
            when :full
              @dropped_frames.add(1_u64)
              sender.flag_warning(
                "slow_consumer",
                "Subscriber lagged at seq_id=#{seq}; frames dropped, reconnect with resume_from_seq to resync"
              )
            when :closed
              dead_ids << sub_id
            end
          end
        ensure
          frame.release
        end

        unless dead_ids.empty?
          @mutex.write do
            dead_ids.each { |id| @subscribers.delete(id) }
          end
        end

        seq
      end

      # Subscribes a client stream, optionally resuming from `resume_from_seq`.
      def subscribe(
        resume_from_seq : UInt64? = nil,
        capacity : Int32 = 16,
      ) : LiveStream
        sub_id = @next_sub_id.add(1_u64) + 1_u64
        live_cancel = CancellationToken.new
        live_sender, live_stream = LiveStream.pipe(capacity, live_cancel, on_close: -> {
          @mutex.write { @subscribers.delete(sub_id) }
          nil
        })

        @mutex.write do
          if @closed.get
            live_sender.finish
          else
            @subscribers[sub_id] = live_sender
          end
        end

        if cursor = resume_from_seq
          @replay_buffer.replay_stream(resume_from_seq: cursor, live_tail: live_stream, capacity: capacity)
        else
          live_stream
        end
      end

      # Closes all active subscriber streams and releases the underlying replay buffer. Idempotent.
      def close : Nil
        return if @closed.swap(true)
        subs = @mutex.write do
          list = @subscribers.values
          @subscribers.clear
          list
        end
        subs.each(&.finish)
        @replay_buffer.close
      end
    end
  end
end
