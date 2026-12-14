defmodule Modbuv.Tcp.Server.Handler do
  @moduledoc false

  use GenServer

  alias Modbuv.{FcMap, RequestCallbacks, Tcp, Telemetry}
  alias Modbuv.Model.Shared

  @spec start_link({port(), map()}) :: {:ok, pid()}
  def start_link({socket, opts}) do
    GenServer.start_link(__MODULE__, {socket, opts})
  end

  @spec child_spec({port(), map()}) :: Supervisor.child_spec()
  def child_spec(args) do
    %{
      id: __MODULE__,
      start: {__MODULE__, :start_link, [args]},
      restart: :temporary
    }
  end

  @impl true
  def init({socket, opts}) do
    Telemetry.put_context(Map.get(opts, :telemetry_context))

    state = %{
      socket: socket,
      model_pid: opts.model_pid,
      parent_pid: opts.parent_pid,
      fc_map: Map.get(opts, :fc_map),
      fc_map_table: Map.get(opts, :fc_map_table),
      unit_fc_maps: Map.get(opts, :unit_fc_maps, %{}),
      timeout: Map.get(opts, :timeout, :infinity),
      read_registers: Map.get(opts, :read_registers),
      read_callback: Map.get(opts, :read_callback),
      write_callback: Map.get(opts, :write_callback),
      connection_callback: Map.get(opts, :connection_callback),
      peers_table: Map.get(opts, :peers_table),
      peer: peer_info(socket),
      notified_connected: false,
      unknown_unit: Map.get(opts, :unknown_unit, :ignore),
      max_buffer_bytes: Map.get(opts, :max_buffer_bytes, 65_536),
      buffer: <<>>
    }

    {:ok, state}
  end

  @impl true
  def handle_info(:socket_ready, state) do
    case :inet.setopts(state.socket, active: :once) do
      :ok ->
        register_peer(state.peers_table, state.peer)
        notify_connection(state.connection_callback, :connected, state.peer)
        {:noreply, %{state | notified_connected: true}, state.timeout}

      {:error, _reason} ->
        {:stop, :normal, state}
    end
  end

  def handle_info({:tcp, _socket, data}, state) do
    combined = state.buffer <> data

    if byte_size(combined) > state.max_buffer_bytes do
      {:stop, :normal, %{state | buffer: <<>>}}
    else
      {adus, buffer} = Tcp.split_adus(combined)
      Enum.each(adus, &handle_adu(&1, state))

      if byte_size(buffer) > state.max_buffer_bytes do
        {:stop, :normal, %{state | buffer: <<>>}}
      else
        case :inet.setopts(state.socket, active: :once) do
          :ok -> {:noreply, %{state | buffer: buffer}, state.timeout}
          {:error, _reason} -> {:stop, :normal, %{state | buffer: buffer}}
        end
      end
    end
  end

  def handle_info({:set_fc_map, new_fc_map}, state) when is_map(new_fc_map) do
    {:noreply, %{state | fc_map: new_fc_map}, state.timeout}
  end

  def handle_info(:timeout, state) do
    {:stop, :normal, state}
  end

  def handle_info({:tcp_closed, _socket}, state), do: {:stop, :normal, state}
  def handle_info({:tcp_error, _socket, _reason}, state), do: {:stop, :normal, state}
  def handle_info(_message, state), do: {:noreply, state, state.timeout}

  @impl true
  def terminate(_reason, state) do
    :gen_tcp.close(state.socket)
    unregister_peer(state.peers_table)

    if state.notified_connected do
      notify_connection(state.connection_callback, :disconnected, state.peer)
    end

    :ok
  end

  defp register_peer(nil, _peer), do: :ok

  defp register_peer(table, peer) do
    :ets.insert(table, {self(), peer})
    :ok
  rescue
    ArgumentError -> :ok
  end

  defp unregister_peer(nil), do: :ok

  defp unregister_peer(table) do
    :ets.delete(table, self())
    :ok
  rescue
    ArgumentError -> :ok
  end

  defp peer_info(socket) do
    case :inet.peername(socket) do
      {:ok, {ip, port}} -> %{ip: ip, port: port}
      _ -> %{}
    end
  end

  defp notify_connection(cb, event, peer) when is_function(cb, 2) do
    cb.(event, peer)
  rescue
    _ -> :ok
  catch
    _, _ -> :ok
  end

  defp notify_connection(_, _, _), do: :ok

  defp handle_adu(adu, state) do
    Telemetry.raw_frame(:rx, :tcp, adu)
    started = System.monotonic_time()
    <<transid::16, _::binary>> = adu
    unit = :binary.at(adu, 6)
    fc_map = FcMap.for_unit(current_fc_map(state), state.unit_fc_maps, unit)

    if known_slave?(state.model_pid, unit) do
      case Tcp.parse_req(adu, fc_map) do
        {:ok, frame, _transid} ->
          process_frame(frame, transid, started, fc_map, state)

        {:error, reason, fc} ->
          if is_integer(fc) and fc in 1..127 do
            send_exception(state.socket, unit, fc, reason, transid)
            notify_exception(state.parent_pid, adu, unit, fc, reason, transid)

            Telemetry.server_request_stop(
              %{
                transport: :tcp,
                role: :server,
                slave: unit,
                fc: fc,
                start_address: nil,
                quantity: nil,
                transaction_id: transid
              },
              started,
              {:error, reason}
            )
          end
      end
    else
      handle_unknown_unit(adu, unit, transid, started, state)
    end
  end

  defp handle_unknown_unit(_adu, _unit, _transid, _started, %{unknown_unit: :ignore}), do: :ok

  defp handle_unknown_unit(
         adu,
         unit,
         transid,
         started,
         %{
           unknown_unit: :gateway_target_failed_to_respond
         } = state
       ) do
    fc = if byte_size(adu) >= 8, do: :binary.at(adu, 7), else: nil

    if is_integer(fc) and fc in 1..127 do
      send_exception(state.socket, unit, fc, :egtarg, transid)
      notify_exception(state.parent_pid, adu, unit, fc, :egtarg, transid)

      Telemetry.server_request_stop(
        %{
          transport: :tcp,
          role: :server,
          slave: unit,
          fc: fc,
          start_address: nil,
          quantity: nil,
          transaction_id: transid
        },
        started,
        {:error, :egtarg}
      )
    end
  end

  defp process_frame(
         {unit, {fc, _, _}, address, _argument} = frame,
         transid,
         started,
         fc_map,
         state
       ) do
    meta = %{
      transport: :tcp,
      role: :server,
      slave: unit,
      fc: fc,
      start_address: address,
      quantity: frame_quantity(frame),
      transaction_id: transid
    }

    case FcMap.lookup(fc_map, fc) do
      {:ok, entry} ->
        result = execute_frame(frame, region(entry), transid, state)

        Telemetry.server_request_stop(meta, started, result)
        notify(state.parent_pid, frame)

      :error ->
        send_exception(state.socket, unit, fc, :efun, transid)
        Telemetry.server_request_stop(meta, started, {:error, :efun})
    end
  end

  defp execute_frame({unit, {fc, _, _}, _, _} = frame, region, transid, state) do
    case RequestCallbacks.execute(frame, region, state) do
      {:ok, values} ->
        send_adu(state.socket, Tcp.pack_res(frame, values, transid))

      {:error, reason} ->
        send_exception(state.socket, unit, fc, reason, transid)
        {:error, reason}

      nil ->
        :ok
    end
  end

  defp frame_quantity({_unit, {_fc, :r, _width}, _addr, count}) when is_integer(count), do: count

  defp frame_quantity({_unit, {_fc, :w, _width}, _addr, values}) when is_list(values),
    do: length(values)

  defp frame_quantity({_unit, {_fc, :w, _width}, _addr, value}) when is_integer(value), do: 1
  defp frame_quantity(_frame), do: nil

  defp region({:r, _width, region}), do: region
  defp region({:w, _width, region, _mode}), do: region

  defp known_slave?(model_pid, unit) do
    Shared.has_unit?(model_pid, unit)
  end

  defp current_fc_map(%{fc_map_table: table}) when not is_nil(table) do
    case :ets.lookup(table, :fc_map) do
      [{:fc_map, fc_map}] -> fc_map
      [] -> %{}
    end
  end

  defp current_fc_map(%{fc_map: fc_map}), do: fc_map

  defp send_exception(socket, unit, fc, reason, transid) do
    send_adu(socket, Tcp.pack_exception(unit, fc, reason, transid))
  end

  defp send_adu(socket, adu) do
    with :ok <- :gen_tcp.send(socket, adu) do
      Telemetry.raw_frame(:tx, :tcp, adu)
    end
  end

  defp notify(nil, _frame), do: :ok
  defp notify(pid, frame), do: send(pid, {:modbuv_tcp, {:server_request, frame}})

  defp notify_exception(nil, _adu, _unit, _fc, _reason, _transid), do: :ok

  defp notify_exception(pid, adu, unit, fc, reason, transid) do
    send(pid, {:modbuv_tcp, {:server_exception, adu, unit, fc, reason, transid}})
  end
end
