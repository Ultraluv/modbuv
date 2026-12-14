defmodule Modbuv.Tcp.Server do
  @moduledoc """
  Modbus TCP server: listens on a port, serves each connection from the shared
  DB, and optionally notifies the owner of parsed requests.
  """

  use GenServer

  alias Modbuv.{FcMap, Model.Shared, RequestCallbacks, Telemetry}
  alias Modbuv.Tcp.Server.{Handler, Supervisor}

  @type register_read_request :: %{
          unit_id: 0..255,
          function_code: 1..127,
          region: :hr | :ir,
          address: 0..65_535,
          quantity: 1..125
        }

  @type register_read_result ::
          {:ok, [0..65_535]}
          | {:error, :illegal_data_address | :server_device_failure | :eaddr | :edevice}

  @type read_registers_callback :: (register_read_request() -> register_read_result())

  @type unknown_unit_policy :: :ignore | :gateway_target_failed_to_respond

  @doc "Starts the TCP server GenServer. `params` must include `:model` and may include `:port`, `:bind_ip`, `:timeout`, `:idle_timeout` (default `:infinity`), `:active`, `:fc_map`, `:unit_fc_maps`, `:fc_map_mode` (`:merge` or `:replace`), `:read_registers`, `:read_callback`, `:write_callback`, `:unknown_unit` (`:ignore` or `:gateway_target_failed_to_respond`), and `:sup_opts`."
  @spec start_link(keyword(), keyword()) :: {:ok, pid()} | {:error, term()}
  def start_link(params, gen_opts \\ []) do
    GenServer.start_link(__MODULE__, {params, self()}, gen_opts)
  end

  @doc "Stops the TCP server GenServer process."
  @spec stop(pid()) :: :ok
  def stop(pid), do: GenServer.stop(pid)

  @doc "Reads or writes the server's local DB using a frame tuple. Validates the frame against the fc_map and returns the result or `{:error, :efun}` for unknown function codes."
  @spec update(pid(), tuple()) :: term()
  def update(pid, frame) do
    case GenServer.call(pid, {:lookup_entry, frame}) do
      {:ok, entry} ->
        validate_entry!(entry, frame)
        GenServer.call(pid, {:update, frame})

      :error ->
        {:error, :efun}
    end
  end

  @doc "Atomically writes a contiguous block of 16-bit registers (`:hr` or `:ir`) directly into the server's local model, independent of `fc_map`."
  @spec put_registers(pid(), 0..255, :hr | :ir, 0..65535, [0..65535]) ::
          :ok | {:error, :einval | :eaddr}
  def put_registers(pid, unit, region, start_address, values) do
    GenServer.call(pid, {:put_registers, unit, region, start_address, values})
  end

  @doc "Returns the raw DB map currently held by the server's shared model."
  @spec get_db(pid()) :: map()
  def get_db(pid), do: GenServer.call(pid, :get_db)

  @doc "Returns the number of currently connected TCP client sessions."
  @spec client_count(pid()) :: non_neg_integer()
  def client_count(pid), do: GenServer.call(pid, :client_count)

  @doc "Returns the list of currently connected TCP client peer maps."
  @spec clients(pid()) :: [map()]
  def clients(pid), do: GenServer.call(pid, :clients)

  @doc "Updates the server's function code mapping at runtime and propagates it to all active handlers. Accepts `mode: :merge | :replace` (default `:merge`)."
  @spec set_fc_map(pid(), map(), keyword()) :: :ok | {:error, term()}
  def set_fc_map(pid, overrides, opts \\ []) when is_map(overrides) and is_list(opts) do
    mode = Keyword.get(opts, :mode, :merge)
    GenServer.call(pid, {:set_fc_map, overrides, mode})
  end

  @impl true
  def init({params, parent_pid}) do
    telemetry_context = Telemetry.put_context(Keyword.get(params, :telemetry_context))
    port = Keyword.get(params, :port, 502)
    timeout = Keyword.get(params, :timeout, 5_000)
    idle_timeout = Keyword.get(params, :idle_timeout, :infinity)
    model = Keyword.fetch!(params, :model)
    active = Keyword.get(params, :active, false)
    parent_pid = if active, do: parent_pid
    fc_map_mode = Keyword.get(params, :fc_map_mode, :merge)
    raw_fc_map = Keyword.get(params, :fc_map, %{})
    bind_ip = Keyword.get(params, :bind_ip)
    read_registers = Keyword.get(params, :read_registers)
    unknown_unit = Keyword.get(params, :unknown_unit, :ignore)
    sup_opts = Keyword.get(params, :sup_opts, [])
    started = System.monotonic_time()

    with {:ok, fc_map} <- FcMap.build(raw_fc_map, fc_map_mode),
         {:ok, unit_fc_maps} <-
           FcMap.build_unit_maps(Keyword.get(params, :unit_fc_maps, %{}), 0..255),
         :ok <- RequestCallbacks.validate(params),
         :ok <- validate_connection_callback(Keyword.get(params, :connection_callback)),
         :ok <- validate_unknown_unit(unknown_unit),
         {:ok, listen_opts, resolved_ip} <- build_listen_opts(bind_ip),
         {:ok, listen} <- :gen_tcp.listen(port, listen_opts) do
      {:ok, actual_port} = :inet.port(listen)
      Telemetry.server_listen_stop(resolved_ip, actual_port, fc_map_mode, started, :ok)
      {:ok, model_pid} = Shared.start_link(model)
      {:ok, sup} = Supervisor.start_link(sup_opts)
      fc_map_table = :ets.new(:modbuv_tcp_fc_map, [:set, :protected, read_concurrency: true])
      :ets.insert(fc_map_table, {:fc_map, fc_map})

      peers_table =
        :ets.new(:modbuv_tcp_peers, [
          :set,
          :public,
          read_concurrency: true,
          write_concurrency: true
        ])

      handler_opts = %{
        model_pid: model_pid,
        parent_pid: parent_pid,
        timeout: idle_timeout,
        read_registers: read_registers,
        read_callback: Keyword.get(params, :read_callback),
        write_callback: Keyword.get(params, :write_callback),
        connection_callback: Keyword.get(params, :connection_callback),
        peers_table: peers_table,
        unknown_unit: unknown_unit,
        unit_fc_maps: unit_fc_maps,
        fc_map_table: fc_map_table,
        max_buffer_bytes: Keyword.get(params, :max_buffer_bytes, 65_536),
        telemetry_context: telemetry_context
      }

      max_children = Keyword.get(sup_opts, :max_children, :infinity)

      {:ok, acceptor} =
        Task.start_link(fn ->
          Telemetry.put_context(telemetry_context)
          accept_loop(listen, sup, handler_opts, max_children, 50)
        end)

      state = %{
        port: actual_port,
        bind_ip: resolved_ip,
        listen: listen,
        sup: sup,
        acceptor: acceptor,
        model_pid: model_pid,
        parent_pid: parent_pid,
        fc_map: fc_map,
        unit_fc_maps: unit_fc_maps,
        fc_map_table: fc_map_table,
        peers_table: peers_table,
        timeout: timeout,
        idle_timeout: idle_timeout,
        read_registers: read_registers,
        unknown_unit: unknown_unit
      }

      {:ok, state}
    else
      {:error, reason} ->
        Telemetry.server_listen_stop(bind_ip, port, fc_map_mode, started, {:error, reason})
        {:stop, reason}
    end
  end

  @impl true
  def handle_call({:update, frame}, _from, state) do
    result =
      with {:ok, entry} <- lookup_entry(state, frame) do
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
      :tcp,
      :server,
      unit,
      region,
      start_address,
      values,
      started,
      result
    )

    {:reply, result, state}
  end

  def handle_call({:lookup_entry, frame}, _from, state) do
    {:reply, lookup_entry(state, frame), state}
  end

  def handle_call(:get_fc_map, _from, state) do
    {:reply, state.fc_map, state}
  end

  def handle_call({:set_fc_map, overrides, mode}, _from, state) do
    case FcMap.build(overrides, mode, state.fc_map) do
      {:ok, new_fc_map} ->
        :ets.insert(state.fc_map_table, {:fc_map, new_fc_map})
        {:reply, :ok, %{state | fc_map: new_fc_map}}

      {:error, reason} ->
        {:reply, {:error, reason}, state}
    end
  end

  def handle_call(:get_db, _from, state) do
    {:reply, Shared.state(state.model_pid), state}
  end

  def handle_call(:client_count, _from, state) do
    count = :ets.info(state.peers_table, :size) || 0
    {:reply, count, state}
  end

  def handle_call(:clients, _from, state) do
    peers =
      state.peers_table
      |> :ets.tab2list()
      |> Enum.map(fn {_pid, peer} -> peer end)

    {:reply, peers, state}
  end

  @impl true
  def terminate(_reason, state) do
    :gen_tcp.close(state.listen)
    DynamicSupervisor.stop(state.sup)
    Process.unlink(state.acceptor)
    Process.exit(state.acceptor, :kill)
    Shared.stop(state.model_pid)
    if :ets.info(state.fc_map_table) != :undefined, do: :ets.delete(state.fc_map_table)
    if :ets.info(state.peers_table) != :undefined, do: :ets.delete(state.peers_table)
    :ok
  end

  defp accept_loop(listen, sup, handler_opts, max_children, backoff_ms) do
    case :gen_tcp.accept(listen) do
      {:ok, socket} ->
        case DynamicSupervisor.start_child(sup, {Handler, {socket, handler_opts}}) do
          {:ok, handler} ->
            case :gen_tcp.controlling_process(socket, handler) do
              :ok ->
                send(handler, :socket_ready)

              {:error, _reason} ->
                :gen_tcp.close(socket)
                DynamicSupervisor.terminate_child(sup, handler)
            end

          {:error, reason} ->
            Telemetry.server_connection_rejected(
              reason,
              max_children,
              handler_opts.telemetry_context
            )

            :gen_tcp.close(socket)
        end

        accept_loop(listen, sup, handler_opts, max_children, 50)

      {:error, :closed} ->
        :ok

      {:error, _reason} ->
        Process.sleep(backoff_ms)
        accept_loop(listen, sup, handler_opts, max_children, min(backoff_ms * 2, 500))
    end
  end

  defp region({:r, _width, region}), do: region
  defp region({:w, _width, region, _mode}), do: region

  defp lookup_entry(state, {unit, {fc, _direction, _width}, _address, _argument}) do
    state.fc_map |> FcMap.for_unit(state.unit_fc_maps, unit) |> FcMap.lookup(fc)
  end

  defp lookup_entry(_state, _frame), do: :error

  defp validate_entry!(entry, {_unit, {_fc, direction, width}, _address, _argument}) do
    validate_entry!(entry, direction, width)
  end

  defp validate_entry!(_entry, _frame) do
    raise ArgumentError, "invalid frame"
  end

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

  defp build_listen_opts(nil) do
    {:ok, [:binary, packet: :raw, active: false, reuseaddr: true, nodelay: true], nil}
  end

  defp build_listen_opts(bind_ip) do
    case parse_bind_ip(bind_ip) do
      {:ok, ip_tuple} when tuple_size(ip_tuple) == 4 ->
        {:ok,
         [:binary, packet: :raw, active: false, reuseaddr: true, nodelay: true, ip: ip_tuple],
         ip_tuple}

      {:ok, ip_tuple} when tuple_size(ip_tuple) == 8 ->
        {:ok,
         [
           :binary,
           :inet6,
           packet: :raw,
           active: false,
           reuseaddr: true,
           nodelay: true,
           ip: ip_tuple
         ], ip_tuple}

      :error ->
        {:error, {:invalid_bind_ip, bind_ip}}
    end
  end

  defp parse_bind_ip({a, b, c, d} = ip)
       when is_integer(a) and a in 0..255 and is_integer(b) and b in 0..255 and is_integer(c) and
              c in 0..255 and is_integer(d) and d in 0..255 do
    {:ok, ip}
  end

  defp parse_bind_ip({a, b, c, d, e, f, g, h} = ip)
       when is_integer(a) and a in 0..65_535 and is_integer(b) and b in 0..65_535 and
              is_integer(c) and c in 0..65_535 and is_integer(d) and d in 0..65_535 and
              is_integer(e) and e in 0..65_535 and is_integer(f) and f in 0..65_535 and
              is_integer(g) and g in 0..65_535 and is_integer(h) and h in 0..65_535 do
    {:ok, ip}
  end

  defp parse_bind_ip(ip) when is_binary(ip) do
    case :inet.parse_address(String.to_charlist(ip)) do
      {:ok, ip_tuple} -> {:ok, ip_tuple}
      {:error, _} -> :error
    end
  end

  defp parse_bind_ip(_other), do: :error

  defp validate_unknown_unit(:ignore), do: :ok
  defp validate_unknown_unit(:gateway_target_failed_to_respond), do: :ok
  defp validate_unknown_unit(other), do: {:error, {:invalid_unknown_unit, other}}

  defp validate_connection_callback(nil), do: :ok
  defp validate_connection_callback(cb) when is_function(cb, 2), do: :ok
  defp validate_connection_callback(other), do: {:error, {:invalid_connection_callback, other}}
end
