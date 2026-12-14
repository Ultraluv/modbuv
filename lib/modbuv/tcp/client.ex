defmodule Modbuv.Tcp.Client do
  @moduledoc """
  Modbus TCP client. In passive mode `request/2` followed by `confirmation/1`
  returns the result synchronously; in active mode responses are sent to
  `d_pid` as `{:modbuv_tcp, frame, result}`.
  """

  use GenServer

  alias Modbuv.{Telemetry, Tcp}

  defstruct ip: {127, 0, 0, 1},
            tcp_port: 502,
            timeout: 5_000,
            active: false,
            d_pid: nil,
            connection_id: nil,
            max_inflight: 65_535,
            socket: nil,
            status: :closed,
            transid: 0,
            sent_transid: nil,
            cmd: nil,
            req_started_at: nil,
            req_meta: nil,
            pending_msg: %{},
            pending_started: %{},
            buffer: <<>>

  @doc "Starts the TCP client GenServer. `params` accepts `:ip`, `:tcp_port`, `:timeout`, `:active`, `:d_pid`, `:connection_id`, and `:max_inflight`; `gen_opts` are passed to `GenServer.start_link/3`."
  @spec start_link(keyword(), keyword()) :: {:ok, pid()} | {:error, term()}
  def start_link(params, gen_opts \\ []) do
    GenServer.start_link(__MODULE__, params, gen_opts)
  end

  @doc "Updates the client's connection parameters (`:ip`, `:tcp_port`, `:timeout`, `:active`, `:d_pid`) while the socket is closed. Returns `:error` if the socket is already connected."
  @spec configure(pid(), keyword()) :: :ok | :error
  def configure(pid, params), do: GenServer.call(pid, {:configure, params})

  @doc "Opens a TCP connection to the configured host and port. Returns `:ok` on success or `{:error, reason}` on failure."
  @spec connect(pid()) :: :ok | {:error, term()}
  def connect(pid), do: GenServer.call(pid, :connect, :infinity)

  @doc "Closes the underlying TCP socket and resets the client state. Always returns `:ok`."
  @spec close(pid()) :: :ok
  def close(pid), do: GenServer.call(pid, :close)

  @doc "Stops the client GenServer process."
  @spec stop(pid()) :: :ok
  def stop(pid), do: GenServer.stop(pid)

  @doc "Returns the current internal state struct of the client."
  @spec state(pid()) :: %__MODULE__{}
  def state(pid), do: GenServer.call(pid, :state)

  @doc "Sends a Modbus frame to the server. In passive mode call `confirmation/1` afterward to receive the result; in active mode returns `:ok` immediately."
  @spec request(pid(), tuple(), keyword()) :: :ok | {:error, term()}
  def request(pid, frame, opts \\ []) when is_list(opts) do
    case Keyword.get(opts, :telemetry_context) do
      nil -> GenServer.call(pid, {:request, frame})
      ctx -> GenServer.call(pid, {:request, frame, Telemetry.normalize_context(ctx)})
    end
  end

  @doc "Waits for and parses the server response for the last `request/2` call in passive mode. Returns `:error` if used in active mode."
  @spec confirmation(pid()) :: :ok | {:ok, list()} | {:error, term()} | :error
  def confirmation(pid), do: GenServer.call(pid, :confirmation, :infinity)

  @doc "Returns and clears the map of pending active-mode messages that have not yet been matched to a response."
  @spec flush(pid()) :: {:ok, map()}
  def flush(pid), do: GenServer.call(pid, :flush)

  @impl true
  def init(params) do
    Telemetry.put_context(Keyword.get(params, :telemetry_context))

    state = %__MODULE__{
      ip: Keyword.get(params, :ip, {127, 0, 0, 1}),
      tcp_port: Keyword.get(params, :tcp_port, 502),
      timeout: Keyword.get(params, :timeout, 5_000),
      active: Keyword.get(params, :active, false),
      d_pid: Keyword.get(params, :d_pid),
      connection_id: Keyword.get(params, :connection_id, self()),
      max_inflight: Keyword.get(params, :max_inflight, 65_535)
    }

    {:ok, state}
  end

  @impl true
  def handle_call({:configure, params}, _from, %__MODULE__{status: :closed} = state) do
    if Keyword.has_key?(params, :telemetry_context) do
      Telemetry.put_context(Keyword.get(params, :telemetry_context))
    end

    new_state = %__MODULE__{
      state
      | ip: Keyword.get(params, :ip, state.ip),
        tcp_port: Keyword.get(params, :tcp_port, state.tcp_port),
        timeout: Keyword.get(params, :timeout, state.timeout),
        active: Keyword.get(params, :active, state.active),
        d_pid: Keyword.get(params, :d_pid, state.d_pid),
        connection_id: Keyword.get(params, :connection_id, state.connection_id),
        max_inflight: Keyword.get(params, :max_inflight, state.max_inflight)
    }

    {:reply, :ok, new_state}
  end

  def handle_call({:configure, _params}, _from, state), do: {:reply, :error, state}

  def handle_call(:connect, _from, %__MODULE__{status: :connected} = state) do
    {:reply, :ok, state}
  end

  def handle_call(:connect, {from, _ref}, state) do
    started = System.monotonic_time()

    result =
      :gen_tcp.connect(
        state.ip,
        state.tcp_port,
        [:binary, packet: :raw, active: state.active, nodelay: true],
        state.timeout
      )

    Telemetry.connect_stop(conn_meta(state), started, result)

    case result do
      {:ok, socket} ->
        new_state = %{state | socket: socket, status: :connected, d_pid: state.d_pid || from}
        {:reply, :ok, new_state}

      {:error, reason} ->
        {:reply, {:error, reason}, state}
    end
  end

  def handle_call(:close, _from, state) do
    {:reply, :ok, close_socket(state, :local_close)}
  end

  def handle_call(:state, _from, state), do: {:reply, state, state}

  def handle_call({:request, _frame}, _from, %{status: :closed} = state) do
    {:reply, {:error, :closed}, state}
  end

  def handle_call({:request, _frame, _req_ctx}, _from, %{status: :closed} = state) do
    {:reply, {:error, :closed}, state}
  end

  def handle_call({:request, _frame}, _from, %__MODULE__{active: false, cmd: cmd} = state)
      when cmd != nil do
    {:reply, {:error, :busy}, state}
  end

  def handle_call(
        {:request, _frame, _req_ctx},
        _from,
        %__MODULE__{active: false, cmd: cmd} = state
      )
      when cmd != nil do
    {:reply, {:error, :busy}, state}
  end

  def handle_call({:request, frame}, from, state) do
    handle_call({:request, frame, %{}}, from, state)
  end

  def handle_call({:request, frame, req_ctx}, _from, state) do
    case allocate_transid(state) do
      {:error, :busy} ->
        {:reply, {:error, :busy}, state}

      {:ok, sent} ->
        adu = Tcp.pack_req(frame, sent)
        req_mode = if state.active, do: :active, else: :passive

        meta =
          Telemetry.merge_context(
            req_ctx,
            Telemetry.request_metadata(:tcp, :client, req_mode, frame, %{
              connection_id: state.connection_id,
              transaction_id: sent
            })
          )

        started = Telemetry.start(meta)

        case :gen_tcp.send(state.socket, adu) do
          :ok ->
            Telemetry.raw_frame(:tx, :tcp, adu, req_ctx)

            if state.active do
              timer_ref =
                if is_integer(state.timeout) and state.timeout > 0 do
                  Process.send_after(self(), {:active_timeout, sent}, state.timeout)
                else
                  nil
                end

              pending = Map.put(state.pending_msg, sent, frame)
              pending_started = Map.put(state.pending_started, sent, {started, meta, timer_ref})

              new_state = %{
                state
                | pending_msg: pending,
                  pending_started: pending_started,
                  transid: next_transid(sent)
              }

              {:reply, :ok, new_state}
            else
              {:reply, :ok,
               %{
                 state
                 | cmd: frame,
                   sent_transid: sent,
                   transid: next_transid(sent),
                   req_started_at: started,
                   req_meta: meta
               }}
            end

          {:error, reason} ->
            Telemetry.stop(meta, started, {:error, reason}, stage: :send)
            {:reply, {:error, reason}, close_socket(state, {:send_error, reason})}
        end
    end
  end

  def handle_call(:confirmation, _from, %{active: true} = state) do
    {:reply, :error, state}
  end

  def handle_call(:confirmation, _from, %{status: :closed} = state) do
    {:reply, {:error, :closed}, state}
  end

  def handle_call(:confirmation, _from, %{cmd: nil} = state) do
    {:reply, {:error, :ebadresp}, state}
  end

  def handle_call(:confirmation, _from, state) do
    deadline = deadline(state.timeout)
    recv_confirmation(state, deadline)
  end

  def handle_call(:flush, _from, state) do
    Enum.each(state.pending_started, fn {_transid, {started, meta, timer_ref}} ->
      cancel_timer(timer_ref)
      Telemetry.stop(meta, started, {:error, :cancelled}, stage: :response)
    end)

    {:reply, {:ok, state.pending_msg}, %{state | pending_msg: %{}, pending_started: %{}}}
  end

  @impl true
  def handle_info({:tcp, _socket, data}, state) do
    {adus, buffer} = Tcp.split_adus(state.buffer <> data)
    new_state = Enum.reduce(adus, %{state | buffer: buffer}, &process_adu/2)
    {:noreply, new_state}
  end

  def handle_info({:active_timeout, transid}, state) do
    case Map.pop(state.pending_msg, transid) do
      {nil, _pending_msg} ->
        {:noreply, state}

      {frame, new_pending_msg} ->
        {entry, new_pending_started} = Map.pop(state.pending_started, transid)

        case entry do
          {started, meta, _timer_ref} ->
            Telemetry.stop(meta, started, {:error, :timeout}, stage: :response)

          nil ->
            :ok
        end

        if is_pid(state.d_pid) do
          send(state.d_pid, {:modbuv_tcp, frame, {:error, :timeout}})
        end

        {:noreply, %{state | pending_msg: new_pending_msg, pending_started: new_pending_started}}
    end
  end

  def handle_info({:tcp_closed, _socket}, state),
    do: {:noreply, close_socket(state, :peer_closed)}

  def handle_info({:tcp_error, _socket, reason}, state),
    do: {:noreply, close_socket(state, {:tcp_error, reason}, {:error, reason})}

  def handle_info(_message, state), do: {:noreply, state}

  @impl true
  def terminate(_reason, %__MODULE__{socket: nil}), do: :ok

  def terminate(_reason, %__MODULE__{} = state) do
    close_socket(state, :local_close)
    :ok
  end

  defp process_adu(adu, state) do
    <<transid::16, _::binary>> = adu

    if Telemetry.raw_frame_enabled?() do
      context =
        case Map.get(state.pending_started, transid) do
          {_, metadata, _} -> metadata
          nil -> nil
        end

      Telemetry.raw_frame(:rx, :tcp, adu, context)
    end

    case Map.fetch(state.pending_msg, transid) do
      :error ->
        state

      {:ok, frame} ->
        if response_matches_frame?(frame, adu) do
          result = Tcp.parse_res(frame, adu)
          new_pending_msg = Map.delete(state.pending_msg, transid)
          {entry, new_pending_started} = Map.pop(state.pending_started, transid)

          case entry do
            {started, meta, timer_ref} ->
              cancel_timer(timer_ref)
              Telemetry.stop(meta, started, result, stage: :response)

            nil ->
              :ok
          end

          if is_pid(state.d_pid), do: send(state.d_pid, {:modbuv_tcp, frame, result})

          %{
            state
            | pending_msg: new_pending_msg,
              pending_started: new_pending_started
          }
        else
          state
        end
    end
  end

  defp response_matches_frame?(
         {slave, {fc, _dir, _width}, _addr, _arg},
         <<_transid::16, 0::16, length::16, unit::8, got_fc::8, _rest::binary>>
       )
       when length in 2..254 do
    unit == slave and (got_fc == fc or got_fc == fc + 0x80)
  end

  defp response_matches_frame?(_frame, _adu), do: false

  defp finish_passive(%__MODULE__{req_started_at: nil} = state, _result) do
    %{state | cmd: nil, sent_transid: nil, req_started_at: nil, req_meta: nil}
  end

  defp finish_passive(state, result) do
    Telemetry.stop(state.req_meta, state.req_started_at, result, stage: :response)
    %{state | cmd: nil, sent_transid: nil, req_started_at: nil, req_meta: nil}
  end

  defp deadline(:infinity), do: :infinity

  defp deadline(timeout) when is_integer(timeout),
    do: System.monotonic_time(:millisecond) + timeout

  defp time_remaining(:infinity), do: :infinity

  defp time_remaining(deadline) when is_integer(deadline) do
    max(deadline - System.monotonic_time(:millisecond), 0)
  end

  defp recv_confirmation(state, deadline) do
    remaining = time_remaining(deadline)

    if remaining != :infinity and remaining <= 0 do
      new_state = finish_passive(state, {:error, :timeout})
      {:reply, {:error, :timeout}, new_state}
    else
      case :gen_tcp.recv(state.socket, 6, remaining) do
        {:ok, <<transid::16, protocol::16, length::16>>}
        when protocol == 0 and length in 2..254 and transid == state.sent_transid ->
          body_remaining = time_remaining(deadline)

          case :gen_tcp.recv(state.socket, length, body_remaining) do
            {:ok, body} ->
              adu = <<transid::16, protocol::16, length::16, body::binary>>
              Telemetry.raw_frame(:rx, :tcp, adu, state.req_meta)
              result = parse_result(Tcp.parse_res(state.cmd, adu))
              new_state = finish_passive(state, result)
              {:reply, result, new_state}

            {:error, :timeout} ->
              # Partial read: header already consumed, but body timed out.
              # Stream alignment broken, must close socket.
              {:reply, {:error, :timeout},
               close_socket(state, :protocol_error, {:error, :timeout})}

            {:error, :closed} ->
              {:reply, {:error, :closed}, close_socket(state, :peer_closed, {:error, :closed})}

            {:error, reason} ->
              {:reply, {:error, reason},
               close_socket(state, {:tcp_error, reason}, {:error, reason})}
          end

        {:ok, <<transid::16, protocol::16, length::16>>}
        when protocol == 0 and length in 2..254 and transid != state.sent_transid ->
          # Stale response from a previously timed-out request.
          # Drain the stale body to keep the stream aligned, then continue waiting for current transid.
          body_remaining = time_remaining(deadline)

          case :gen_tcp.recv(state.socket, length, body_remaining) do
            {:ok, stale_body} ->
              if Telemetry.raw_frame_enabled?() do
                Telemetry.raw_frame(
                  :rx,
                  :tcp,
                  <<transid::16, protocol::16, length::16, stale_body::binary>>
                )
              end

              recv_confirmation(state, deadline)

            {:error, :timeout} ->
              {:reply, {:error, :timeout},
               close_socket(state, :protocol_error, {:error, :timeout})}

            {:error, :closed} ->
              {:reply, {:error, :closed}, close_socket(state, :peer_closed, {:error, :closed})}

            {:error, reason} ->
              {:reply, {:error, reason},
               close_socket(state, {:tcp_error, reason}, {:error, reason})}
          end

        {:ok, bad_header} ->
          # Corrupted header - stream framing is invalid, must close socket
          Telemetry.raw_frame(
            :rx,
            :tcp,
            bad_header,
            Map.merge(state.req_meta || %{}, %{decode_error: true, reason: :invalid_mbap_header})
          )

          {:reply, {:error, :ebadresp}, close_socket(state, :protocol_error, {:error, :ebadresp})}

        {:error, :timeout} ->
          # Slave/server response timeout on header read (0 bytes read from socket).
          # TCP connection remains healthy; do NOT close the socket.
          new_state = finish_passive(state, {:error, :timeout})
          {:reply, {:error, :timeout}, new_state}

        {:error, :closed} ->
          {:reply, {:error, :closed}, close_socket(state, :peer_closed, {:error, :closed})}

        {:error, reason} ->
          {:reply, {:error, reason}, close_socket(state, {:tcp_error, reason}, {:error, reason})}
      end
    end
  end

  defp parse_result(nil), do: :ok
  defp parse_result(values) when is_list(values), do: {:ok, values}
  defp parse_result({:error, reason}), do: {:error, reason}
  defp parse_result(_other), do: {:error, :ebadresp}

  defp next_transid(transid) when transid + 1 > 0xFFFF, do: 0
  defp next_transid(transid), do: transid + 1

  defp allocate_transid(%__MODULE__{active: false, transid: tid}), do: {:ok, tid}

  defp allocate_transid(%__MODULE__{
         active: true,
         transid: start_tid,
         pending_msg: pending,
         max_inflight: max_inflight
       }) do
    if map_size(pending) >= max_inflight or map_size(pending) >= 65_536 do
      {:error, :busy}
    else
      find_free_transid(start_tid, pending, 0)
    end
  end

  defp find_free_transid(_tid, _pending, 65_536), do: {:error, :busy}

  defp find_free_transid(tid, pending, attempts) do
    if Map.has_key?(pending, tid) do
      find_free_transid(next_transid(tid), pending, attempts + 1)
    else
      {:ok, tid}
    end
  end

  defp conn_meta(%__MODULE__{} = state) do
    %{
      transport: :tcp,
      role: :client,
      connection_id: state.connection_id,
      host: state.ip,
      port: state.tcp_port
    }
  end

  defp close_socket(state, close_reason, inflight_result \\ {:error, :closed})

  defp close_socket(%__MODULE__{socket: nil} = state, _close_reason, _inflight_result) do
    %{
      state
      | status: :closed,
        cmd: nil,
        sent_transid: nil,
        req_started_at: nil,
        req_meta: nil,
        pending_msg: %{},
        pending_started: %{},
        buffer: <<>>
    }
  end

  defp close_socket(%__MODULE__{} = state, close_reason, inflight_result) do
    passive_inflight = if state.req_started_at != nil, do: 1, else: 0
    inflight_count = passive_inflight + map_size(state.pending_started)

    if state.req_started_at != nil do
      Telemetry.stop(state.req_meta, state.req_started_at, inflight_result, stage: :response)
    end

    Enum.each(state.pending_started, fn {transid, {started, meta, timer_ref}} ->
      cancel_timer(timer_ref)
      Telemetry.stop(meta, started, inflight_result, stage: :response)

      if is_pid(state.d_pid) do
        case Map.fetch(state.pending_msg, transid) do
          {:ok, frame} -> send(state.d_pid, {:modbuv_tcp, frame, inflight_result})
          :error -> :ok
        end
      end
    end)

    :gen_tcp.close(state.socket)
    Telemetry.connection_closed(conn_meta(state), close_reason, inflight_count)

    %__MODULE__{
      state
      | socket: nil,
        status: :closed,
        cmd: nil,
        sent_transid: nil,
        req_started_at: nil,
        req_meta: nil,
        pending_msg: %{},
        pending_started: %{},
        buffer: <<>>
    }
  end

  defp cancel_timer(ref) when is_reference(ref), do: Process.cancel_timer(ref)
  defp cancel_timer(_ref), do: :ok
end
