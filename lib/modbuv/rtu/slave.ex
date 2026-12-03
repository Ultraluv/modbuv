defmodule Modbuv.Rtu.Slave do
  @moduledoc """
  Modbus RTU slave. The UART runs with `Modbuv.Rtu.Framer` in active mode;
  complete frames are decoded, applied to the shared DB, and answered.
  """

  use GenServer

  require Logger

  alias Modbuv.Rtu.Transport
  alias Modbuv.{FcMap, Rtu, Telemetry}
  alias Modbuv.Model.Shared
  alias Modbuv.Rtu.Framer

  defstruct model_pid: nil,
            parent_pid: nil,
            tty: nil,
            uart_pid: nil,
            transport: Transport.UART,
            uart_opts: [],
            fc_map: %{},
            read_registers: nil,
            status: :closed

  @doc "Starts the RTU slave GenServer. `params` must include `:tty` and `:model`, and may include `:active`, `:timeout`, `:uart_opts`, `:fc_map`, `:fc_map_mode` (`:merge` or `:replace`), and `:read_registers`."
  @spec start_link(keyword(), keyword()) :: {:ok, pid()} | {:error, term()}
  def start_link(params, gen_opts \\ []) do
    GenServer.start_link(__MODULE__, {params, self()}, gen_opts)
  end

  @doc "Stops the RTU slave GenServer process."
  @spec stop(pid()) :: :ok
  def stop(pid), do: GenServer.stop(pid)

  @doc "Returns the current internal state struct of the RTU slave."
  @spec state(pid()) :: %__MODULE__{}
  def state(pid), do: GenServer.call(pid, :state)

  @doc "Applies a frame tuple to the slave's local DB, similar to `Tcp.Server.update/2`. Validates the frame against the fc_map and returns the result."
  @spec request(pid(), tuple()) :: term()
  def request(pid, frame) do
    state = GenServer.call(pid, :state)

    case lookup_entry(state.fc_map, frame) do
      {:ok, entry} ->
        validate_entry!(entry, frame)
        GenServer.call(pid, {:request, frame})

      :error ->
        {:error, :efun}
    end
  end

  @doc "Returns the raw DB map currently held by the slave's shared model."
  @spec get_db(pid()) :: map()
  def get_db(pid), do: GenServer.call(pid, :get_db)

  @doc "Sends raw bytes directly over the UART without any framing or encoding. Useful for injecting pre-built RTU frames or test data."
  @spec raw_write(pid(), binary()) :: :ok
  def raw_write(pid, data), do: GenServer.call(pid, {:raw_write, data})

  @doc "Atomically writes a contiguous block of 16-bit registers (`:hr` or `:ir`) directly into the slave's local model, independent of `fc_map`."
  @spec put_registers(pid(), 0..255, :hr | :ir, 0..65535, [0..65535]) ::
          :ok | {:error, :einval | :eaddr}
  def put_registers(pid, unit, region, start_address, values) do
    GenServer.call(pid, {:put_registers, unit, region, start_address, values})
  end

  @doc "Updates the slave's function code mapping at runtime and updates the UART framer. Accepts `mode: :merge | :replace` (default `:merge`)."
  @spec set_fc_map(pid(), map(), keyword()) :: :ok | {:error, term()}
  def set_fc_map(pid, overrides, opts \\ []) when is_map(overrides) and is_list(opts) do
    mode = Keyword.get(opts, :mode, :merge)
    GenServer.call(pid, {:set_fc_map, overrides, mode})
  end

  @impl true
  def init({params, parent_pid}) do
    active = Keyword.get(params, :active, false)
    tty = Keyword.fetch!(params, :tty)
    model = Keyword.fetch!(params, :model)
    timeout = Keyword.get(params, :timeout, 5_000)
    default_uart_opts = [speed: 115_200, rx_framing_timeout: timeout]
    uart_opts = Keyword.merge(default_uart_opts, Keyword.get(params, :uart_opts, []))
    fc_map_mode = Keyword.get(params, :fc_map_mode, :merge)
    raw_fc_map = Keyword.get(params, :fc_map, %{})
    read_registers = Keyword.get(params, :read_registers)

    with {:ok, fc_map} <- FcMap.build(raw_fc_map, fc_map_mode),
         :ok <- validate_read_registers(read_registers) do
      parent_pid = if active, do: parent_pid

      transport = Transport.resolve_transport(params, tty)
      {:ok, model_pid} = Shared.start_link(model)
      {:ok, uart_pid} = transport.start_link()

      started = System.monotonic_time()

      open_result =
        transport.open(
          uart_pid,
          tty,
          [framing: {Framer, fc_map: fc_map}, active: true] ++ uart_opts
        )

      Telemetry.serial_open_stop(:slave, tty, started, open_result)

      status =
        case open_result do
          :ok -> :open
          {:error, _reason} -> :closed
        end

      state = %__MODULE__{
        model_pid: model_pid,
        parent_pid: parent_pid,
        tty: tty,
        uart_pid: uart_pid,
        transport: transport,
        uart_opts: uart_opts,
        fc_map: fc_map,
        read_registers: read_registers,
        status: status
      }

      {:ok, state}
    else
      {:error, reason} ->
        {:stop, reason}
    end
  end

  @impl true
  def handle_call(:state, _from, state), do: {:reply, state, state}

  def handle_call({:request, frame}, _from, state) do
    result =
      with {_slave, {fc, _direction, _width}, _address, _argument} <- frame,
           {:ok, entry} <- FcMap.lookup(state.fc_map, fc) do
        state.model_pid |> Shared.apply(frame, region(entry)) |> unwrap()
      else
        _ -> {:error, :efun}
      end

    {:reply, result, state}
  end

  def handle_call({:put_registers, unit, region, start_address, values}, _from, state) do
    started = System.monotonic_time()
    result = Shared.put_registers(state.model_pid, unit, region, start_address, values)

    Telemetry.put_registers_stop(
      :rtu,
      :slave,
      unit,
      region,
      start_address,
      values,
      started,
      result
    )

    {:reply, result, state}
  end

  def handle_call(:get_db, _from, state) do
    {:reply, Shared.state(state.model_pid), state}
  end

  def handle_call({:raw_write, data}, _from, state) do
    state.transport.write(state.uart_pid, data)
    {:reply, :ok, state}
  end

  def handle_call({:set_fc_map, overrides, mode}, _from, state) do
    case FcMap.build(overrides, mode, state.fc_map) do
      {:ok, new_fc_map} ->
        configure_result =
          if state.status == :open and is_pid(state.uart_pid) and Process.alive?(state.uart_pid) do
            state.transport.configure(state.uart_pid, framing: {Framer, fc_map: new_fc_map})
          else
            :ok
          end

        case configure_result do
          :ok -> {:reply, :ok, %{state | fc_map: new_fc_map}}
          {:error, reason} -> {:reply, {:error, reason}, state}
        end

      {:error, reason} ->
        {:reply, {:error, reason}, state}
    end
  end

  @impl true
  def terminate(_reason, state) do
    state.transport.close(state.uart_pid)
    state.transport.stop(state.uart_pid)
    Shared.stop(state.model_pid)
    :ok
  end

  @impl true
  def handle_info({tag, _device, frame}, state)
      when tag in [:circuits_uart, :modbuv_transport] and is_binary(frame) do
    handle_frame(frame, state)
    {:noreply, state}
  end

  def handle_info({tag, _device, {:error, :ecrc, raw}}, state)
      when tag in [:circuits_uart, :modbuv_transport] do
    started = System.monotonic_time()
    notify(state.parent_pid, {:slave_error, raw, :ecrc})

    slave = if is_binary(raw) and byte_size(raw) >= 1, do: :binary.at(raw, 0), else: nil
    fc = if is_binary(raw) and byte_size(raw) >= 2, do: :binary.at(raw, 1), else: nil

    Telemetry.server_request_stop(
      %{
        transport: :rtu,
        role: :slave,
        tty: state.tty,
        slave: slave,
        fc: fc,
        start_address: nil,
        quantity: nil
      },
      started,
      {:error, :ecrc}
    )

    {:noreply, state}
  end

  def handle_info({tag, _device, {:error, reason, raw}}, state)
      when tag in [:circuits_uart, :modbuv_transport] do
    notify(state.parent_pid, {:slave_error, raw, reason})
    {:noreply, state}
  end

  def handle_info({tag, _device, {:partial, data}}, state)
      when tag in [:circuits_uart, :modbuv_transport] do
    Logger.warning("Modbuv RTU slave partial frame: #{inspect(data, base: :hex)}")
    {:noreply, state}
  end

  def handle_info(_message, state), do: {:noreply, state}

  defp handle_frame(raw, state) do
    started = System.monotonic_time()

    case Rtu.parse_req(raw, state.fc_map) do
      {:ok, {0, {fc, :w, _width}, address, _argument} = frame} ->
        handle_broadcast_write(frame, fc, address, started, state)

      {:ok, {slave, {fc, direction, width}, address, argument} = frame} ->
        if known_slave?(state.model_pid, slave) do
          meta = %{
            transport: :rtu,
            role: :slave,
            tty: state.tty,
            slave: slave,
            fc: fc,
            start_address: address,
            quantity: frame_quantity(frame)
          }

          case FcMap.lookup(state.fc_map, fc) do
            {:ok, entry} ->
              region = region(entry)

              result =
                cond do
                  direction == :r and not Rtu.response_fits?(frame) ->
                    send_response(state, Rtu.pack_exception(slave, fc, :einval))
                    {:error, :einval}

                  direction == :r and address + argument > 65_536 ->
                    send_response(state, Rtu.pack_exception(slave, fc, :eaddr))
                    {:error, :eaddr}

                  true ->
                    execute_frame(
                      frame,
                      slave,
                      fc,
                      direction,
                      width,
                      region,
                      address,
                      argument,
                      state
                    )
                end

              Telemetry.server_request_stop(meta, started, result)
              notify(state.parent_pid, {:slave_request, frame})

            :error ->
              send_response(state, Rtu.pack_exception(slave, fc, :efun))
              Telemetry.server_request_stop(meta, started, {:error, :efun})
          end
        end

      {:error, reason, fc} ->
        maybe_exception(raw, fc, reason, started, state)
    end
  end

  defp handle_broadcast_write(
         {0, {fc, :w, width}, address, argument} = frame,
         fc,
         address,
         started,
         state
       ) do
    meta = %{
      transport: :rtu,
      role: :slave,
      tty: state.tty,
      slave: 0,
      fc: fc,
      start_address: address,
      quantity: frame_quantity(frame)
    }

    case FcMap.lookup(state.fc_map, fc) do
      {:ok, entry} ->
        region = region(entry)
        units = state.model_pid |> Shared.state() |> Map.keys() |> Enum.filter(&(&1 in 1..247))

        Enum.each(units, fn unit ->
          Shared.apply(state.model_pid, {unit, {fc, :w, width}, address, argument}, region)
        end)

        # Per Modbus over Serial Line spec, broadcast writes MUST remain silent on the bus.
        Telemetry.server_request_stop(meta, started, :ok)
        notify(state.parent_pid, {:slave_request, frame})

      :error ->
        Telemetry.server_request_stop(meta, started, {:error, :efun})
    end
  end

  defp execute_frame(
         frame,
         slave,
         fc,
         :r,
         :reg,
         region,
         address,
         quantity,
         %{read_registers: callback} = state
       )
       when is_function(callback, 1) and region in [:hr, :ir] do
    req = %{
      unit_id: slave,
      function_code: fc,
      region: region,
      address: address,
      quantity: quantity
    }

    case invoke_read_registers(callback, req, quantity) do
      {:ok, values} ->
        send_response(state, Rtu.pack_res(frame, values))

      {:error, reason} ->
        send_response(state, Rtu.pack_exception(slave, fc, reason))
        {:error, reason}
    end
  end

  defp execute_frame(frame, slave, fc, _direction, _width, region, _address, _argument, state) do
    case Shared.apply(state.model_pid, frame, region) do
      {:ok, values} ->
        send_response(state, Rtu.pack_res(frame, values))

      {:error, reason} ->
        send_response(state, Rtu.pack_exception(slave, fc, reason))
        {:error, reason}

      nil ->
        :ok
    end
  end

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

  defp validate_read_registers(nil), do: :ok
  defp validate_read_registers(fun) when is_function(fun, 1), do: :ok
  defp validate_read_registers(other), do: {:error, {:invalid_read_registers, other}}

  defp maybe_exception(_raw, _fc, :ecrc, _started, _state), do: :ok

  defp maybe_exception(raw, fc, reason, started, state)
       when is_integer(fc) and fc in 1..127 and byte_size(raw) >= 1 do
    slave = :binary.at(raw, 0)

    if known_slave?(state.model_pid, slave) do
      send_response(state, Rtu.pack_exception(slave, fc, reason))
      notify(state.parent_pid, {:slave_exception, raw, slave, fc, reason})

      Telemetry.server_request_stop(
        %{
          transport: :rtu,
          role: :slave,
          tty: state.tty,
          slave: slave,
          fc: fc,
          start_address: nil,
          quantity: nil
        },
        started,
        {:error, reason}
      )
    end
  end

  defp maybe_exception(_raw, _fc, _reason, _started, _state), do: :ok

  defp known_slave?(model_pid, slave) do
    model_pid |> Shared.state() |> Map.has_key?(slave)
  end

  defp send_response(state, adu) do
    case state.transport.write(state.uart_pid, adu) do
      :ok ->
        :ok

      {:error, reason} ->
        Logger.warning("Modbuv RTU slave write failed: #{inspect(reason)}")
        {:error, reason}
    end
  end

  defp frame_quantity({_slave, {_fc, :r, _width}, _addr, count}) when is_integer(count), do: count

  defp frame_quantity({_slave, {_fc, :w, _width}, _addr, values}) when is_list(values),
    do: length(values)

  defp frame_quantity({_slave, {_fc, :w, _width}, _addr, value}) when is_integer(value), do: 1
  defp frame_quantity(_frame), do: nil

  defp region({:r, _width, region}), do: region
  defp region({:w, _width, region, _mode}), do: region

  defp lookup_entry(fc_map, {_slave, {fc, _direction, _width}, _address, _argument}),
    do: FcMap.lookup(fc_map, fc)

  defp lookup_entry(_fc_map, _frame), do: :error

  defp validate_entry!(entry, {_slave, {_fc, direction, width}, _address, _argument}) do
    validate_entry!(entry, direction, width)
  end

  defp validate_entry!(_entry, _frame), do: raise(ArgumentError, "invalid frame")

  defp notify(nil, _message), do: :ok
  defp notify(pid, message), do: send(pid, {:modbuv_rtu, message})

  defp validate_entry!({entry_direction, entry_width, _region}, direction, width)
       when entry_direction == direction and entry_width == width,
       do: true

  defp validate_entry!({entry_direction, entry_width, _region, _mode}, direction, width)
       when entry_direction == direction and entry_width == width,
       do: true

  defp validate_entry!(_entry, _direction, _width) do
    raise ArgumentError, "frame direction/width must match the fc_map entry"
  end

  defp unwrap({:ok, values}), do: values
  defp unwrap(other), do: other
end
