require "sync"
require "queryflow-cluster"
require "./stream"

module QueryFlow
  module LiveFlight
    # Generalized scatter-gather query coordinator running across a gossip-backed
    # `Cluster::ClusterMembership`.
    #
    # Execution topology:
    # - Launches `local_cold` ONCE (when present, e.g. shared cold object-store scan)
    # - Launches `local_hot` on this node
    # - Launches one concurrent fiber per peer in `membership.live_peers` (or
    #   role-filtered via `live_peers_with_role`) calling `remote_hot.call(peer)`
    #   or pooled streaming `FlightClientPool#do_get` guarded by `leg_timeout`
    # - Propagates `tenant_id` (`x-tenant-id`), `auth_token` (`authorization`),
    #   and custom headers across all cluster scatter-gather legs
    # - Converts remote peer errors or timeouts into `FrameKind::Warning`
    #   (`warning_code: "peer_unavailable"`) so healthy peers still deliver partial results
    # - Merges all legs via `StreamMultiplexer.merge_legs`
    #
    # ```
    # coordinator = QueryFlow::LiveFlight::ClusterQueryCoordinator.new(membership, leg_timeout: 15.seconds)
    # stream = coordinator.scatter_gather_flight(Arrow::Flight::Ticket.new("sql:SELECT 1"))
    # while frame = stream.next_frame
    #   frame.release
    # end
    # coordinator.close
    # ```
    class ClusterQueryCoordinator
      # Gossip-backed cluster membership registry used to discover live peer nodes.
      getter membership : Cluster::ClusterMembership
      # Maximum wall-clock timeout applied to connecting and draining bounded remote legs.
      getter leg_timeout : Time::Span
      # Optional idle timeout applied between frames on live remote legs.
      getter live_idle_timeout : Time::Span?
      # Pooled Arrow Flight gRPC client used for remote peer fan-out legs.
      getter client_pool : Arrow::Flight::FlightClientPool
      # Default tenant identifier propagated via `x-tenant-id` on remote legs.
      getter tenant_id : String?
      # Default bearer token propagated via `authorization` on remote legs.
      getter auth_token : String?
      # Default custom HTTP/2 headers propagated on every remote leg.
      getter headers : Hash(String, String)

      @owns_pool : Bool

      # Creates a `ClusterQueryCoordinator` backed by `membership`.
      #
      # When `client_pool` is omitted, an internal `Arrow::Flight::FlightClientPool`
      # is allocated and owned by this coordinator (closed by `#close`).
      def initialize(
        @membership : Cluster::ClusterMembership,
        @leg_timeout : Time::Span = 30.seconds,
        client_pool : Arrow::Flight::FlightClientPool? = nil,
        @tenant_id : String? = nil,
        @auth_token : String? = nil,
        headers : Hash(String, String) = {} of String => String,
        @live_idle_timeout : Time::Span? = nil,
      )
        @headers = headers.dup
        if cp = client_pool
          @client_pool = cp
          @owns_pool = false
        else
          @client_pool = Arrow::Flight::FlightClientPool.new(
            auth_token: @auth_token,
            headers: build_leg_headers,
            read_timeout: @leg_timeout,
            write_timeout: @leg_timeout,
          )
          @owns_pool = true
        end
      end

      # Closes the underlying `client_pool` if it was created by this coordinator.
      def close : Nil
        @client_pool.close if @owns_pool
      end

      # Builds effective HTTP/2 headers for a remote scatter-gather leg, merging
      # coordinator defaults with per-query overrides (`tenant_id`, `auth_token`, `headers`).
      def build_leg_headers(
        tenant_id : String? = nil,
        auth_token : String? = nil,
        headers : Hash(String, String)? = nil,
      ) : Hash(String, String)
        merged = {} of String => String
        @headers.each { |k, v| merged[k.downcase] = v }

        eff_tenant = tenant_id || @tenant_id
        merged["x-tenant-id"] = eff_tenant if eff_tenant

        eff_tok = auth_token || @auth_token
        if eff_tok
          merged["authorization"] = eff_tok.starts_with?("Bearer ") ? eff_tok : "Bearer #{eff_tok}"
        end

        if extra = headers
          extra.each { |k, v| merged[k.downcase] = v }
        end

        merged
      end

      # Parses a peer's `query_addr` (e.g. `"127.0.0.1:8815"` or `"grpc://127.0.0.1:8815"`)
      # into `{host, port}`.
      def self.parse_peer_addr(addr : String) : {String, Int32}
        cleaned = addr.sub(/\Agrpc(?:\+tls)?:\/\//, "")
        colon = cleaned.rindex(':') || raise Error.new("Invalid peer query_addr #{addr.inspect}: missing port")
        host = cleaned[0...colon]
        port = cleaned[(colon + 1)..].to_i? || raise Error.new("Invalid peer port in #{addr.inspect}")
        {host, port}
      end

      # Streams a single remote peer leg via the shared `FlightClientPool`
      # (no per-query TCP socket creation!), propagating tenant/auth headers.
      def remote_flight_leg(
        peer : Cluster::PeerInfo,
        ticket : Arrow::Flight::Ticket,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        tenant_id : String? = nil,
        auth_token : String? = nil,
        headers : Hash(String, String)? = nil,
        capacity : Int32 = 16,
      ) : LiveStream
        host, port = self.class.parse_peer_addr(peer.query_addr)
        leg_headers = build_leg_headers(tenant_id: tenant_id, auth_token: auth_token, headers: headers)
        cancel = CancellationToken.new
        batch_stream = @client_pool.do_get(host, port, ticket, pool, headers: leg_headers)

        on_close = -> do
          batch_stream.close
          nil
        end

        LiveStream.spawn(capacity, cancel, on_close: on_close) do |sender|
          start = Time.instant
          rows = 0_i64
          begin
            next unless sender.send(LiveFrame.schema(batch_stream.schema))
            batch_stream.each_batch do |batch|
              rows += batch.row_count.to_i64
              unless sender.send(LiveFrame.data(batch))
                break
              end
            end
            elapsed_us = (Time.instant - start).total_microseconds.to_i64
            sender.send(LiveFrame.complete(QueryStats.new(rows_returned: rows, execution_time_us: elapsed_us)))
          ensure
            batch_stream.close
          end
        end
      end

      # Returns `true` when `query_max_time_ns` is strictly older than the hot
      # retention horizon (`now_ns - hot_retention_ns`), allowing the coordinator
      # to skip ALL hot ingester fan-out legs for historical queries.
      def hot_legs_pruned?(
        query_max_time_ns : Int64?,
        hot_retention_ns : Int64?,
        now_ns : Int64 = Time.utc.to_unix_ns.to_i64,
      ) : Bool
        return false unless query_max_time_ns && hot_retention_ns
        query_max_time_ns < (now_ns - hot_retention_ns)
      end

      # Runs a pooled Flight scatter-gather across `membership` peers (optionally
      # filtered by `role`, e.g. `Cluster::NodeRole::Ingester`) propagating
      # `tenant_id`, `auth_token`, and custom headers.
      #
      # - When `query_max_time_ns` < `Time.utc.to_unix_ns - hot_retention_ns`,
      #   skips ALL hot ingester fan-out legs (zero network calls for historical queries).
      # - When `target_peers` is provided (e.g. from `membership.route_ingesters`),
      #   fans out ONLY to those `RF` target peers instead of the full cluster.
      def scatter_gather_flight(
        ticket : Arrow::Flight::Ticket,
        live : Bool = false,
        local_cold : Proc(LiveStream)? = nil,
        local_hot : Proc(LiveStream)? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        tenant_id : String? = nil,
        auth_token : String? = nil,
        headers : Hash(String, String)? = nil,
        role : Cluster::NodeRole? = nil,
        capacity : Int32 = 16,
        query_max_time_ns : Int64? = nil,
        hot_retention_ns : Int64? = nil,
        target_peers : Array(Cluster::PeerInfo)? = nil,
        live_idle_timeout : Time::Span? = nil,
      ) : LiveStream
        remote_fn = ->(peer : Cluster::PeerInfo) : LiveStream {
          remote_flight_leg(
            peer,
            ticket,
            pool: pool,
            tenant_id: tenant_id,
            auth_token: auth_token,
            headers: headers,
            capacity: capacity,
          )
        }

        if lh = local_hot
          scatter_gather(
            live: live,
            local_cold: local_cold,
            local_hot: lh,
            remote_hot: remote_fn,
            capacity: capacity,
            tenant_id: tenant_id,
            auth_token: auth_token,
            headers: headers,
            role: role,
            query_max_time_ns: query_max_time_ns,
            hot_retention_ns: hot_retention_ns,
            target_peers: target_peers,
            live_idle_timeout: live_idle_timeout,
          )
        else
          legs = [] of LiveStream
          leg_headers = build_leg_headers(tenant_id: tenant_id, auth_token: auth_token, headers: headers)
          if cold = local_cold
            legs << wrap_local_leg("local_cold", live, cold, capacity, leg_headers)
          end
          unless hot_legs_pruned?(query_max_time_ns, hot_retention_ns)
            peers = if tp = target_peers
                      tp
                    else
                      role ? @membership.live_peers_with_role(role) : @membership.live_peers
                    end
            peers.each do |peer|
              legs << wrap_remote_leg(peer, live, remote_fn, capacity, leg_headers, live_idle_timeout)
            end
          end
          StreamMultiplexer.merge_legs(legs, live: live, capacity: capacity)
        end
      end

      # Executes a generalized scatter-gather across an optional `local_cold` leg,
      # the `local_hot` leg, and each peer leg produced by `remote_hot`, merging
      # all resulting streams via `StreamMultiplexer.merge_legs`.
      #
      # Remote peer errors and timeouts are converted into non-fatal
      # `FrameKind::Warning` (`"peer_unavailable"`) frames so healthy peers still
      # return partial results.
      #
      # ```
      # stream = coordinator.scatter_gather(
      #   live: false,
      #   local_cold: nil,
      #   local_hot: -> { QueryFlow::LiveFlight::LiveStream.from_frames([QueryFlow::LiveFlight::LiveFrame.complete]) },
      #   remote_hot: ->(peer : QueryFlow::Cluster::PeerInfo) {
      #     coordinator.remote_flight_leg(peer, Arrow::Flight::Ticket.new("sql:SELECT 1"))
      #   },
      # )
      # stream.each(&.release)
      # ```
      def scatter_gather(
        live : Bool,
        local_cold : Proc(LiveStream)?,
        local_hot : Proc(LiveStream),
        remote_hot : Proc(Cluster::PeerInfo, LiveStream),
        capacity : Int32 = 16,
        tenant_id : String? = nil,
        auth_token : String? = nil,
        headers : Hash(String, String)? = nil,
        role : Cluster::NodeRole? = nil,
        query_max_time_ns : Int64? = nil,
        hot_retention_ns : Int64? = nil,
        target_peers : Array(Cluster::PeerInfo)? = nil,
        live_idle_timeout : Time::Span? = nil,
      ) : LiveStream
        legs = [] of LiveStream
        leg_headers = build_leg_headers(tenant_id: tenant_id, auth_token: auth_token, headers: headers)

        if cold = local_cold
          legs << wrap_local_leg("local_cold", live, cold, capacity, leg_headers)
        end

        unless hot_legs_pruned?(query_max_time_ns, hot_retention_ns)
          if tp = target_peers
            if tp.any? { |p| p.node_id == @membership.node_id }
              legs << wrap_local_leg("local_hot", live, local_hot, capacity, leg_headers)
            end
            tp.each do |peer|
              next if peer.node_id == @membership.node_id
              legs << wrap_remote_leg(peer, live, remote_hot, capacity, leg_headers, live_idle_timeout)
            end
          else
            legs << wrap_local_leg("local_hot", live, local_hot, capacity, leg_headers)

            peers = role ? @membership.live_peers_with_role(role) : @membership.live_peers
            peers.each do |peer|
              legs << wrap_remote_leg(peer, live, remote_hot, capacity, leg_headers, live_idle_timeout)
            end
          end
        end

        StreamMultiplexer.merge_legs(legs, live: live, capacity: capacity)
      end

      private class LegStreamHolder
        @mutex = Sync::Mutex.new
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
        leg_headers : Hash(String, String) = {} of String => String,
      ) : LiveStream
        holder = LegStreamHolder.new
        cancel = CancellationToken.new
        on_close = -> { holder.close }

        LiveStream.spawn(capacity, cancel, on_close: on_close) do |sender|
          begin
            leg_stream = if leg_headers.empty?
                           provider.call
                         else
                           Arrow::Flight::RequestContext.with_current(Arrow::Flight::RequestContext.new(leg_headers)) do
                             provider.call
                           end
                         end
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
        leg_headers : Hash(String, String) = {} of String => String,
        live_idle_timeout : Time::Span? = nil,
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
              ps = if leg_headers.empty?
                     remote_hot.call(peer)
                   else
                     Arrow::Flight::RequestContext.with_current(Arrow::Flight::RequestContext.new(leg_headers)) do
                       remote_hot.call(peer)
                     end
                   end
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
              eff_idle = live_idle_timeout || @live_idle_timeout
              if eff_idle
                loop do
                  break if sender.cancelled?
                  res = ps.next_frame_with_timeout(eff_idle)
                  case res
                  when :timeout
                    emit_peer_unavailable(sender, peer, "live leg idle timeout after #{eff_idle}", live)
                    break
                  when nil
                    break
                  when LiveFrame
                    break unless sender.send(res)
                  end
                end
              else
                while (frame = ps.next_frame)
                  break unless sender.send(frame)
                end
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
