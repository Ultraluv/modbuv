defmodule Modbuv.Tcp.Server.Handler do
  @moduledoc false

  use GenServer

  alias Modbuv.{Codec, FcMap, Tcp, Telemetry}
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
    state = %{
      socket: socket,
      model_pid: opts.model_pid,
      parent_pid: opts.parent_pid,
      fc_map: Map.get(opts, :fc_map),
      fc_map_table: Map.get(opts, :fc_map_table),
      timeout: Map.get(opts, :timeout, :infinity),
      read_registers: Map.get(opts, :read_registers),
      unknown_unit: Map.get(opts, :unknown_unit, :ignore),
      buffer: <<>>
    }

    {:ok, state}
  end

  @impl true
  def handle_info(:socket_ready, state) do
    :inet.setopts(state.socket, active: :once)
    {:noreply, state, state.timeout}
  end

  def handle_info({:tcp, _socket, data}, state) do
    {adus, buffer} = Tcp.split_adus(state.buffer <> data)
    Enum.each(adus, &handle_adu(&1, state))
    :inet.setopts(state.socket, active: :once)
    {:noreply, %{state | buffer: buffer}, state.timeout}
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
    :ok
  end

  defp handle_adu(adu, state) do
    started = System.monotonic_time()
    <<transid::16, _::binary>> = adu
    unit = :binary.at(adu, 6)
    fc_map = current_fc_map(state)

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
         {unit, {fc, direction, width}, address, argument} = frame,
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
        region = region(entry)

        result =
          case validate_read_request(frame) do
            {:error, reason} ->
              send_exception(state.socket, unit, fc, reason, transid)
              {:error, reason}

            :ok ->
              execute_frame(
                frame,
                unit,
                fc,
                direction,
                width,
                region,
                address,
                argument,
                transid,
                state
              )
          end

        Telemetry.server_request_stop(meta, started, result)
        notify(state.parent_pid, frame)

      :error ->
        send_exception(state.socket, unit, fc, :efun, transid)
        Telemetry.server_request_stop(meta, started, {:error, :efun})
    end
  end

  defp execute_frame(
         frame,
         unit,
         fc,
         :r,
         :reg,
         region,
         address,
         quantity,
         transid,
         %{read_registers: callback} = state
       )
       when is_function(callback, 1) and region in [:hr, :ir] do
    req = %{
      unit_id: unit,
      function_code: fc,
      region: region,
      address: address,
      quantity: quantity
    }

    case invoke_read_registers(callback, req, quantity) do
      {:ok, values} ->
        :gen_tcp.send(state.socket, Tcp.pack_res(frame, values, transid))

      {:error, reason} ->
        send_exception(state.socket, unit, fc, reason, transid)
        {:error, reason}
    end
  end

  defp execute_frame(
         frame,
         unit,
         fc,
         _direction,
         _width,
         region,
         _address,
         _argument,
         transid,
         state
       ) do
    case Shared.apply(state.model_pid, frame, region) do
      {:ok, values} ->
        :gen_tcp.send(state.socket, Tcp.pack_res(frame, values, transid))

      {:error, reason} ->
        send_exception(state.socket, unit, fc, reason, transid)
        {:error, reason}

      nil ->
        :ok
    end
  end

  defp validate_read_request({_unit, {fc, :r, :reg}, address, count}) when fc in [3, 4] do
    cond do
      not is_integer(count) or count < 1 or count > 125 -> {:error, :einval}
      address + count > 65_536 -> {:error, :eaddr}
      true -> :ok
    end
  end

  defp validate_read_request({_unit, {_fc, :r, _width}, address, count} = frame) do
    cond do
      not Codec.response_encodable?(frame) -> {:error, :einval}
      address + count > 65_536 -> {:error, :eaddr}
      true -> :ok
    end
  end

  defp validate_read_request(_frame), do: :ok

  defp invoke_read_registers(callback, req, quantity) do
    try do
      case callback.(req) do
        {:ok, values} when is_list(values) and length(values) == quantity ->
          if Enum.all?(values, &(is_integer(&1) and &1 in 0..65_535)) do
            {:ok, values}
          else
            {:error, :edevice}
          end

        {:error, reason} when reason in [:illegal_data_address, :eaddr] ->
          {:error, :eaddr}

        {:error, reason} when reason in [:server_device_failure, :edevice] ->
          {:error, :edevice}

        _other ->
          {:error, :edevice}
      end
    rescue
      _ -> {:error, :edevice}
    catch
      _, _ -> {:error, :edevice}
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
    model_pid |> Shared.state() |> Map.has_key?(unit)
  end

  defp current_fc_map(%{fc_map_table: table}) when not is_nil(table) do
    case :ets.lookup(table, :fc_map) do
      [{:fc_map, fc_map}] -> fc_map
      [] -> %{}
    end
  end

  defp current_fc_map(%{fc_map: fc_map}), do: fc_map

  defp send_exception(socket, unit, fc, reason, transid) do
    :gen_tcp.send(socket, Tcp.pack_exception(unit, fc, reason, transid))
  end

  defp notify(nil, _frame), do: :ok
  defp notify(pid, frame), do: send(pid, {:modbuv_tcp, {:server_request, frame}})

  defp notify_exception(nil, _adu, _unit, _fc, _reason, _transid), do: :ok

  defp notify_exception(pid, adu, unit, fc, reason, transid) do
    send(pid, {:modbuv_tcp, {:server_exception, adu, unit, fc, reason, transid}})
  end
end
