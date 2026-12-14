require "querious-cluster"
require "./stream"

module Querious
  module LiveFlight
    # Generalized scatter-gather query coordinator running across a gossip-backed
    # `Cluster::ClusterMembership`.
    #
    # Execution topology:
    # - Launches `local_cold` ONCE (when present, e.g. shared cold object-store scan)
    # - Launches `local_hot` on this node
    # - Launches one concurrent fiber per peer in `membership.live_peers` calling
    #   `remote_hot.call(peer)` guarded by `leg_timeout`
    # - Converts remote peer errors or timeouts into `FrameKind::Warning`
    #   (`warning_code: "peer_unavailable"`) so healthy peers still deliver partial results
    # - Merges all legs via `StreamMultiplexer.merge_legs`
    class ClusterQueryCoordinator
      getter membership : Cluster::ClusterMembership
      getter leg_timeout : Time::Span

      def initialize(
        @membership : Cluster::ClusterMembership,
        @leg_timeout : Time::Span = 30.seconds,
      )
      end

      def scatter_gather(
        live : Bool,
        local_cold : Proc(LiveStream)?,
        local_hot : Proc(LiveStream),
        remote_hot : Proc(Cluster::PeerInfo, LiveStream),
        capacity : Int32 = 16,
      ) : LiveStream
        legs = [] of LiveStream

        if cold = local_cold
          legs << wrap_local_leg("local_cold", live, cold, capacity)
        end

        legs << wrap_local_leg("local_hot", live, local_hot, capacity)

        @membership.live_peers.each do |peer|
          legs << wrap_remote_leg(peer, live, remote_hot, capacity)
        end

        StreamMultiplexer.merge_legs(legs, live: live, capacity: capacity)
      end

      private class LegStreamHolder
        @mutex = Mutex.new
        @stream : LiveStream? = nil
        @closed : Bool = false

        def attach(stream : LiveStream) : Bool
          already_closed = @mutex.synchronize do
            if @closed
              true
            else
              @stream = stream
              false
            end
          end

          if already_closed
            stream.close
            return false
          end
          true
        end

        def close : Nil
          target = @mutex.synchronize do
            @closed = true
            s = @stream
            @stream = nil
            s
          end
          target.try(&.close)
        end
      end

      private def wrap_local_leg(
        label : String,
        live : Bool,
        provider : Proc(LiveStream),
        capacity : Int32,
      ) : LiveStream
        holder = LegStreamHolder.new
        cancel = CancellationToken.new
        on_close = -> { holder.close }

        LiveStream.spawn(capacity, cancel, on_close: on_close) do |sender|
          begin
            leg_stream = provider.call
            unless holder.attach(leg_stream)
              next
            end

            while (frame = leg_stream.next_frame)
              break unless sender.send(frame)
            end
          rescue ex
            unless sender.cancelled?
              sender.send(LiveFrame.warning("local_leg_error", "#{label} failed: #{ex.message || ex.class.name}"))
              sender.send(LiveFrame.complete(QueryStats.new(warning_count: 1_i64))) unless live
            end
          ensure
            holder.close
          end
        end
      end

      private def wrap_remote_leg(
        peer : Cluster::PeerInfo,
        live : Bool,
        remote_hot : Proc(Cluster::PeerInfo, LiveStream),
        capacity : Int32,
      ) : LiveStream
        holder = LegStreamHolder.new
        cancel = CancellationToken.new
        connect_ch = Channel(LiveStream | Exception).new(1)
        on_close = -> do
          connect_ch.close
          while (late = connect_ch.receive?)
            late.close if late.is_a?(LiveStream)
          end
          holder.close
        end
        timeout_span = @leg_timeout

        LiveStream.spawn(capacity, cancel, on_close: on_close) do |sender|
          deadline = Time.instant + timeout_span

          spawn do
            begin
              ps = remote_hot.call(peer)
              if cancel.cancelled?
                ps.close
              else
                begin
                  connect_ch.send(ps)
                rescue Channel::ClosedError
                  ps.close
                end
              end
            rescue ex
              begin
                connect_ch.send(ex)
              rescue Channel::ClosedError
              end
            end
          end

          begin
            remaining = deadline - Time.instant
            peer_stream : LiveStream? = nil

            if remaining <= Time::Span.zero
              connect_ch.close
              emit_peer_unavailable(sender, peer, "timed out after #{timeout_span}", live)
              next
            end

            select
            when res = connect_ch.receive?
              case res
              when LiveStream
                peer_stream = res
              when Exception
                emit_peer_unavailable(sender, peer, res.message || res.class.name, live)
                next
              else
                next
              end
            when timeout(remaining)
              connect_ch.close
              # Drain if a stream raced into the channel right before close.
              while (late = connect_ch.receive?)
                late.close if late.is_a?(LiveStream)
              end
              emit_peer_unavailable(sender, peer, "timed out after #{timeout_span}", live)
              next
            end

            ps = peer_stream.not_nil!
            unless holder.attach(ps)
              next
            end

            if live
              while (frame = ps.next_frame)
                break unless sender.send(frame)
              end
            else
              loop do
                break if sender.cancelled?
                rem = deadline - Time.instant
                if rem <= Time::Span.zero
                  emit_peer_unavailable(sender, peer, "timed out after #{timeout_span}", live)
                  break
                end

                res = ps.next_frame_with_timeout(rem)
                case res
                when :timeout
                  emit_peer_unavailable(sender, peer, "timed out after #{timeout_span}", live)
                  break
                when nil
                  break
                when LiveFrame
                  break unless sender.send(res)
                end
              end
            end
          rescue ex
            unless sender.cancelled?
              emit_peer_unavailable(sender, peer, ex.message || ex.class.name, live)
            end
          ensure
            connect_ch.close
            holder.close
          end
        end
      end

      private def emit_peer_unavailable(
        sender : LiveStreamSender,
        peer : Cluster::PeerInfo,
        reason : String,
        live : Bool,
      ) : Nil
        return if sender.cancelled?
        msg = "Peer #{peer.node_id} (#{peer.query_addr}) unavailable: #{reason}"
        sender.send(LiveFrame.warning("peer_unavailable", msg))
        sender.send(LiveFrame.complete(QueryStats.new(warning_count: 1_i64))) unless live
      end
    end
  end
end
