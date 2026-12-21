defmodule Modbuv.Rtu.Master do
  @moduledoc """
  Modbus RTU master. Reads raw UART bytes and frames replies from the request
  currently in flight. Only one request may be in flight at a time.
  """

  use GenServer

  alias Modbuv.Rtu.Transport
  alias Modbuv.{Rtu, Telemetry}

  defstruct parent_pid: nil,
            tty: nil,
            active: false,
            uart_pid: nil,
            transport: Transport.UART,
            timeout: 5_000,
            turnaround_delay: 0,
            retry_quiet_ms: 0,
            uart_opts: [],
            status: :closed,
            generation: 0,
            cmd: nil,
            req_ref: nil,
            req_started_at: nil,
            req_meta: nil,
            task_pid: nil,
            last_cmd: nil,
            last_timed_out_at: nil

  @doc "Starts the RTU master GenServer. `params` must include `:tty` and may include `:active`, `:timeout`, `:turnaround_delay`, `:retry_quiet_ms`, `:uart_opts`, and `:transport`."
  @spec start_link(keyword(), keyword()) :: {:ok, pid()} | {:error, term()}
  def start_link(params, gen_opts \\ []) do
    GenServer.start_link(__MODULE__, {params, self()}, gen_opts)
  end

  @doc "Stops the RTU master GenServer process."
  @spec stop(pid()) :: :ok
  def stop(pid), do: GenServer.stop(pid)

  @doc "Returns the current internal state struct of the RTU master."
  @spec state(pid()) :: %__MODULE__{}
  def state(pid), do: GenServer.call(pid, :state)

  @doc "Updates the master's connection parameters (`:tty`, `:active`, `:timeout`, `:turnaround_delay`, `:uart_opts`, `:transport`) at runtime, reopening the UART port."
  @spec configure(pid(), keyword()) :: :ok
  def configure(pid, params), do: GenServer.call(pid, {:configure, params})

  @fatal_serial_errors [:eio, :ebadf, :enodev, :enxio, :epipe, :closed]

  @doc "Opens the UART port for the configured TTY device. Returns `:ok` on success or `{:error, reason}` on failure."
  @spec open(pid()) :: :ok | {:error, term()}
  def open(pid), do: GenServer.call(pid, :open)

  @doc "Closes the UART port. Returns `:ok` and clears any pending command."
  @spec close(pid()) :: :ok
  def close(pid), do: GenServer.call(pid, :close)

  @doc "Packs and sends a Modbus frame over RTU. In passive mode blocks until the slave responds; in active mode returns `:ok` and delivers the result to `parent_pid`."
  @spec request(pid(), tuple(), keyword()) :: :ok | {:ok, list()} | {:error, term()}
  def request(pid, frame, opts \\ []) when is_list(opts) do
    adu = Rtu.pack_req(frame)

    case Keyword.get(opts, :telemetry_context) do
      nil ->
        GenServer.call(pid, {:request, frame, adu}, :infinity)

      ctx ->
        GenServer.call(pid, {:request, frame, adu, Telemetry.normalize_context(ctx)}, :infinity)
    end
  end

  @doc "Re-reads the UART for the last sent command in passive mode. Returns `nil` if no command has been sent yet, or `:error` in active mode."
  @spec read(pid()) :: nil | :ok | {:ok, list()} | {:error, term()}
  def read(pid), do: GenServer.call(pid, :read, :infinity)

  @impl true
  def init({params, parent_pid}) do
    Telemetry.put_context(Keyword.get(params, :telemetry_context))
    active = Keyword.get(params, :active, false)
    tty = Keyword.fetch!(params, :tty)
    timeout = Keyword.get(params, :timeout, 5_000)
    turnaround_delay = Keyword.get(params, :turnaround_delay, 0)
    retry_quiet_ms = Keyword.get(params, :retry_quiet_ms, 0)
    uart_opts = Keyword.get(params, :uart_opts, speed: 115_200)
    parent_pid = if active, do: parent_pid

    transport = Transport.resolve_transport(params, tty)
    {:ok, uart_pid} = transport.start_link()
    {status, _} = open_uart(transport, uart_pid, tty, uart_opts)

    state = %__MODULE__{
      parent_pid: parent_pid,
      tty: tty,
      active: active,
      uart_pid: uart_pid,
      transport: transport,
      timeout: timeout,
      turnaround_delay: turnaround_delay,
      retry_quiet_ms: retry_quiet_ms,
      uart_opts: uart_opts,
      status: status
    }

    {:ok, state}
  end

  @impl true
  def handle_call(:state, _from, state), do: {:reply, state, state}

  def handle_call(:open, _from, %__MODULE__{status: :open} = state) do
    {:reply, :ok, state}
  end

  def handle_call(:open, _from, %__MODULE__{} = state) do
    {status, reply} = open_uart(state.transport, state.uart_pid, state.tty, state.uart_opts)

    {:reply, reply,
     %{
       state
       | status: status,
         generation: state.generation + 1
     }}
  end

  def handle_call(:close, _from, %__MODULE__{} = state) do
    state = abort_inflight(state, {:error, :closed})
    state.transport.close(state.uart_pid)

    {:reply, :ok,
     %{
       state
       | status: :closed,
         generation: state.generation + 1,
         cmd: nil,
         req_ref: nil,
         req_started_at: nil,
         req_meta: nil,
         task_pid: nil,
         last_cmd: nil
     }}
  end

  def handle_call({:request, _frame, _adu}, _from, %__MODULE__{status: :closed} = state) do
    {:reply, {:error, :closed}, state}
  end

  def handle_call({:request, _frame, _adu, _req_ctx}, _from, %__MODULE__{status: :closed} = state) do
    {:reply, {:error, :closed}, state}
  end

  def handle_call({:request, _frame, _adu}, _from, %__MODULE__{cmd: cmd} = state)
      when cmd != nil do
    {:reply, {:error, :busy}, state}
  end

  def handle_call({:request, _frame, _adu, _req_ctx}, _from, %__MODULE__{cmd: cmd} = state)
      when cmd != nil do
    {:reply, {:error, :busy}, state}
  end

  def handle_call({:request, frame, adu}, from, %__MODULE__{} = state) do
    handle_call({:request, frame, adu, %{}}, from, state)
  end

  def handle_call({:request, frame, adu, req_ctx}, _from, %__MODULE__{} = state) do
    maybe_wait_retry_quiet(state)

    metadata =
      Telemetry.merge_context(
        req_ctx,
        Telemetry.request_metadata(:rtu, :master, mode(state), frame, %{tty: state.tty})
      )

    started = Telemetry.start(metadata)

    with :ok <- state.transport.flush(state.uart_pid),
         :ok <- state.transport.write(state.uart_pid, adu) do
      Telemetry.raw_rtu_frame(:tx, state.transport, adu, req_ctx)

      cond do
        broadcast?(frame) and state.active and state.turnaround_delay > 0 ->
          master = self()
          gen = state.generation
          req_ref = make_ref()
          delay = state.turnaround_delay

          {:ok, task_pid} =
            Task.start(fn ->
              Process.sleep(delay)

              send(
                master,
                {:async_done, gen, req_ref, frame, :ok, %{crc_errors: 0, dropped_bytes: 0}}
              )
            end)

          {:reply, :ok,
           %{
             state
             | cmd: frame,
               req_ref: req_ref,
               req_started_at: started,
               req_meta: metadata,
               task_pid: task_pid
           }}

        broadcast?(frame) ->
          if state.turnaround_delay > 0, do: Process.sleep(state.turnaround_delay)

          Telemetry.stop(metadata, started, :ok,
            stage: :response,
            measurements: %{crc_errors: 0, dropped_bytes: 0}
          )

          if state.active, do: notify(state.parent_pid, frame, :ok)
          {:reply, :ok, %{state | cmd: nil, last_cmd: frame, last_timed_out_at: nil}}

        state.active ->
          master = self()
          gen = state.generation
          req_ref = make_ref()
          uart_pid = state.uart_pid
          transport = state.transport
          timeout = state.timeout

          {:ok, task_pid} =
            Task.start(fn ->
              {result, stats} =
                read_reply_with_stats(transport, uart_pid, frame, timeout, metadata)

              send(master, {:async_done, gen, req_ref, frame, result, stats})
            end)

          {:reply, :ok,
           %{
             state
             | cmd: frame,
               req_ref: req_ref,
               req_started_at: started,
               req_meta: metadata,
               task_pid: task_pid
           }}

        true ->
          {result, stats} =
            read_reply_with_stats(state.transport, state.uart_pid, frame, state.timeout, metadata)

          Telemetry.stop(metadata, started, result, stage: :response, measurements: stats)

          timed_out_at =
            if result == {:error, :timeout}, do: System.monotonic_time(:millisecond), else: nil

          next_state = %{state | cmd: nil, last_cmd: frame, last_timed_out_at: timed_out_at}
          next_state = maybe_close_on_fatal(next_state, result)
          {:reply, result, next_state}
      end
    else
      {:error, reason} ->
        Telemetry.stop(metadata, started, {:error, reason}, stage: :send)
        next_state = maybe_close_on_fatal(state, {:error, reason})
        {:reply, {:error, reason}, next_state}
    end
  end

  def handle_call(:read, _from, %__MODULE__{active: true} = state), do: {:reply, :error, state}
  def handle_call(:read, _from, %__MODULE__{last_cmd: nil} = state), do: {:reply, nil, state}

  def handle_call(:read, _from, %__MODULE__{last_cmd: {0, _, _, _}} = state),
    do: {:reply, :ok, state}

  def handle_call(:read, _from, state) do
    {:reply, read_reply(state.transport, state.uart_pid, state.last_cmd, state.timeout), state}
  end

  def handle_call({:configure, params}, {caller, _ref}, %__MODULE__{} = state) do
    state = abort_inflight(state, {:error, :closed})
    state.transport.close(state.uart_pid)
    state.transport.stop(state.uart_pid)

    active = if params[:active] == nil, do: state.active, else: params[:active]
    tty = params[:tty] || state.tty
    timeout = params[:timeout] || state.timeout
    turnaround_delay = Keyword.get(params, :turnaround_delay, state.turnaround_delay)
    retry_quiet_ms = Keyword.get(params, :retry_quiet_ms, state.retry_quiet_ms)
    uart_opts = params[:uart_opts] || state.uart_opts
    parent_pid = if active and state.parent_pid == nil, do: caller, else: state.parent_pid

    transport = Transport.resolve_transport(params, tty)
    {:ok, uart_pid} = transport.start_link()
    {status, _} = open_uart(transport, uart_pid, tty, uart_opts)

    new_state = %__MODULE__{
      state
      | parent_pid: parent_pid,
        tty: tty,
        active: active,
        uart_pid: uart_pid,
        transport: transport,
        timeout: timeout,
        turnaround_delay: turnaround_delay,
        retry_quiet_ms: retry_quiet_ms,
        uart_opts: uart_opts,
        status: status,
        generation: state.generation + 1,
        cmd: nil,
        req_ref: nil,
        req_started_at: nil,
        req_meta: nil,
        task_pid: nil,
        last_cmd: nil,
        last_timed_out_at: nil
    }

    {:reply, :ok, new_state}
  end

  @impl true
  def handle_info(
        {:async_done, gen, req_ref, frame, result, stats},
        %__MODULE__{generation: gen, req_ref: req_ref} = state
      ) do
    if state.req_started_at != nil do
      Telemetry.stop(state.req_meta, state.req_started_at, result,
        stage: :response,
        measurements: stats
      )
    end

    notify(state.parent_pid, frame, result)

    timed_out_at =
      if result == {:error, :timeout}, do: System.monotonic_time(:millisecond), else: nil

    {:noreply,
     %{
       state
       | cmd: nil,
         req_ref: nil,
         req_started_at: nil,
         req_meta: nil,
         task_pid: nil,
         last_cmd: frame,
         last_timed_out_at: timed_out_at
     }}
  end

  def handle_info({:async_done, _old_gen, _old_ref, _frame, _result, _stats}, state) do
    {:noreply, state}
  end

  def handle_info(_message, state), do: {:noreply, state}

  @impl true
  def terminate(_reason, %__MODULE__{} = state) do
    _ = abort_inflight(state, {:error, :closed})
    state.transport.close(state.uart_pid)
    state.transport.stop(state.uart_pid)
    :ok
  end

  defp abort_inflight(%__MODULE__{cmd: nil} = state, _result), do: state

  defp abort_inflight(%__MODULE__{} = state, result) do
    if is_pid(state.task_pid) and Process.alive?(state.task_pid) do
      Process.exit(state.task_pid, :kill)
    end

    if state.req_started_at != nil do
      Telemetry.stop(state.req_meta, state.req_started_at, result,
        stage: :response,
        measurements: %{crc_errors: 0, dropped_bytes: 0}
      )
    end

    if state.active do
      notify(state.parent_pid, state.cmd, result)
    end

    %{state | cmd: nil, req_ref: nil, req_started_at: nil, req_meta: nil, task_pid: nil}
  end

  defp maybe_wait_retry_quiet(%__MODULE__{retry_quiet_ms: quiet, last_timed_out_at: ts})
       when is_integer(quiet) and quiet > 0 and is_integer(ts) do
    elapsed = System.monotonic_time(:millisecond) - ts
    if elapsed < quiet, do: Process.sleep(quiet - elapsed)
  end

  defp maybe_wait_retry_quiet(_state), do: :ok

  defp read_reply(transport, uart_pid, frame, timeout) do
    {result, _stats} = read_reply_with_stats(transport, uart_pid, frame, timeout)
    result
  end

  defp read_reply_with_stats(transport, uart_pid, frame, timeout, context \\ nil) do
    deadline = System.monotonic_time(:millisecond) + timeout

    scan_buffer(
      transport,
      uart_pid,
      frame,
      <<>>,
      deadline,
      %{crc_errors: 0, dropped_bytes: 0},
      context,
      :receiving
    )
  end

  defp scan_buffer(_transport, _uart_pid, _frame, <<>>, _deadline, stats, _context, :final) do
    {{:error, :timeout}, stats}
  end

  defp scan_buffer(transport, uart_pid, frame, buffer, deadline, stats, context, phase) do
    case Rtu.response_length(frame, buffer) do
      {:ok, length} when byte_size(buffer) >= length ->
        adu = binary_part(buffer, 0, length)

        result = Rtu.parse_res(frame, adu)

        unless result in [{:error, :ecrc}, {:error, :ebadresp}] do
          Telemetry.raw_rtu_frame(:rx, transport, adu, context)
        end

        case result do
          values when is_list(values) ->
            {{:ok, values}, stats}

          nil ->
            {:ok, stats}

          {:error, :ecrc} ->
            <<_drop, rest::binary>> = buffer

            next_stats = %{
              stats
              | crc_errors: stats.crc_errors + 1,
                dropped_bytes: stats.dropped_bytes + 1
            }

            scan_buffer(transport, uart_pid, frame, rest, deadline, next_stats, context, phase)

          {:error, :ebadresp} ->
            <<_drop, rest::binary>> = buffer
            next_stats = %{stats | dropped_bytes: stats.dropped_bytes + 1}
            scan_buffer(transport, uart_pid, frame, rest, deadline, next_stats, context, phase)

          {:error, reason} ->
            {{:error, reason}, stats}
        end

      {:ok, _length} ->
        handle_incomplete(transport, uart_pid, frame, buffer, deadline, stats, context, phase)

      :more ->
        handle_incomplete(transport, uart_pid, frame, buffer, deadline, stats, context, phase)

      {:error, :ebadresp} when byte_size(buffer) > 0 ->
        <<_drop, rest::binary>> = buffer
        next_stats = %{stats | dropped_bytes: stats.dropped_bytes + 1}
        scan_buffer(transport, uart_pid, frame, rest, deadline, next_stats, context, phase)

      {:error, reason} ->
        {{:error, reason}, stats}
    end
  end

  defp handle_incomplete(transport, uart_pid, frame, buffer, deadline, stats, context, :receiving) do
    continue_read(transport, uart_pid, frame, buffer, deadline, stats, context)
  end

  defp handle_incomplete(
         transport,
         uart_pid,
         frame,
         <<_drop, rest::binary>>,
         deadline,
         stats,
         context,
         :final
       ) do
    next_stats = %{stats | dropped_bytes: stats.dropped_bytes + 1}
    scan_buffer(transport, uart_pid, frame, rest, deadline, next_stats, context, :final)
  end

  defp continue_read(transport, uart_pid, frame, buffer, deadline, stats, context) do
    remaining = deadline - System.monotonic_time(:millisecond)

    if remaining <= 0 do
      scan_buffer(transport, uart_pid, frame, buffer, deadline, stats, context, :final)
    else
      case transport.read(uart_pid, remaining) do
        {:ok, ""} ->
          scan_buffer(transport, uart_pid, frame, buffer, deadline, stats, context, :final)

        {:ok, {:error, reason, _message}} ->
          {{:error, reason}, stats}

        {:ok, {:partial, data}} ->
          scan_buffer(
            transport,
            uart_pid,
            frame,
            buffer <> data,
            deadline,
            stats,
            context,
            :receiving
          )

        {:ok, data} when is_binary(data) ->
          scan_buffer(
            transport,
            uart_pid,
            frame,
            buffer <> data,
            deadline,
            stats,
            context,
            :receiving
          )

        {:error, reason} ->
          {{:error, reason}, stats}
      end
    end
  end

  defp open_uart(transport, uart_pid, tty, uart_opts) do
    started = System.monotonic_time()
    result = transport.open(uart_pid, tty, [active: false] ++ uart_opts)
    Telemetry.serial_open_stop(:master, tty, started, result)

    case result do
      :ok -> {:open, :ok}
      {:error, reason} -> {:closed, {:error, reason}}
    end
  end

  defp maybe_close_on_fatal(state, {:error, reason}) when reason in @fatal_serial_errors do
    _ = state.transport.close(state.uart_pid)
    %{state | status: :closed, generation: state.generation + 1}
  end

  defp maybe_close_on_fatal(state, _result), do: state

  defp broadcast?({0, {_fc, :w, _width}, _address, _argument}), do: true
  defp broadcast?(_frame), do: false

  defp mode(%__MODULE__{active: true}), do: :active
  defp mode(%__MODULE__{}), do: :passive

  defp notify(nil, _frame, _result), do: :ok

  defp notify(pid, frame, {:ok, values}),
    do: send(pid, {:modbuv_rtu, {:slave_response, frame, values}})

  defp notify(pid, frame, :ok),
    do: send(pid, {:modbuv_rtu, {:slave_response, frame, :ok}})

  defp notify(pid, frame, {:error, reason}),
    do: send(pid, {:modbuv_rtu, {:slave_error, frame, reason}})
end
