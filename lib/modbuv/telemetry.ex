defmodule Modbuv.Telemetry do
  @moduledoc """
  Telemetry instrumentation for `Modbuv.Tcp.Client`, `Modbuv.Rtu.Master`, and `Modbuv.Rtu.Slave`.

  ## Events

  ### Connection & Serial Lifecycle
  * `[:modbuv, :connection, :connect, :stop]` — emitted on every TCP connect attempt.
    * Measurements: `%{duration: native, monotonic_time: native}`
    * Metadata: `%{transport: :tcp, role: :client, connection_id: term(), host: term(), port: integer(), result: :ok | :error, reason: term() | nil}`
  * `[:modbuv, :connection, :closed]` — emitted once when an established TCP connection transitions to `:closed`.
    * Measurements: `%{system_time: native}`
    * Metadata: `%{transport: :tcp, role: :client, connection_id: term(), host: term(), port: integer(), reason: term(), inflight_count: non_neg_integer()}`
  * `[:modbuv, :serial, :open, :stop]` — emitted on every RTU serial port open attempt.
    * Measurements: `%{duration: native, monotonic_time: native}`
    * Metadata: `%{transport: :rtu, role: :master | :slave, tty: term(), result: :ok | :error, reason: atom() | term() | nil, raw_reason: term() | nil}`

  ### Request Lifecycle
  * `[:modbuv, :request, :start]` — emitted immediately before a request enters the transport send attempt.
    * Measurements: `%{system_time: native}`
    * Metadata: `%{transport: :tcp | :rtu, role: :client | :master, mode: :passive | :active, slave: integer(), fc: integer(), start_address: integer() | nil, quantity: integer() | nil}` plus `connection_id` & `transaction_id` for TCP, or `tty` for RTU.
  * `[:modbuv, :request, :stop]` — emitted exactly once when a request finishes, times out, fails to send, or is aborted by disconnect.
    * Measurements: `%{duration: native, monotonic_time: native}` (monotonic duration from the start of the send attempt; RTU responses also include `crc_errors` and `dropped_bytes`).
    * Metadata: all start metadata plus:
      * `:stage` — `:send` or `:response`
      * `:result` — `:ok`, `:timeout`, `:exception`, `:closed`, or `:error`
      * `:reason` — `nil` on `:ok`, or the underlying error/exception reason
      * `:exception_code` — Modbus exception code (`1..11` or raw integer) when `:result` is `:exception`, otherwise `nil`

  ### Server & Model Lifecycle
  * `[:modbuv, :server, :listen, :stop]` — emitted on every TCP server bind/listen attempt.
    * Measurements: `%{duration: native, monotonic_time: native}`
    * Metadata: `%{transport: :tcp, role: :server, bind_ip: term(), port: integer(), fc_map_mode: :merge | :replace | term(), result: :ok | :error, reason: term() | nil}`
  * `[:modbuv, :server, :request, :stop]` — emitted when a TCP server handler or RTU slave finishes serving a request or returning an exception.
    * Measurements: `%{duration: native, monotonic_time: native}`
    * Metadata: `%{transport: :tcp | :rtu, role: :server | :slave, slave: integer(), fc: integer(), start_address: integer() | nil, quantity: integer() | nil, result: :ok | :exception | :error, reason: term() | nil, exception_code: integer() | nil}` plus `transaction_id` (TCP) or `tty` (RTU).
  * `[:modbuv, :model, :put_registers, :stop]` — emitted on every `put_registers/5` local model update on TCP Server or RTU Slave.
    * Measurements: `%{duration: native, monotonic_time: native, quantity: non_neg_integer()}`
    * Metadata: `%{transport: :tcp | :rtu, role: :server | :slave, unit: term(), region: term(), start_address: term(), quantity: non_neg_integer(), result: :ok | :error, reason: term() | nil}`
  """

  alias Modbuv.Codec

  @closed_reasons [:closed, :econnreset, :enotconn, :epipe]
  @context_key :modbuv_telemetry_context

  @doc """
  Normalizes an optional caller-supplied `telemetry_context` map to flat scalar values.
  """
  @spec normalize_context(term()) :: map()
  def normalize_context(ctx) when is_map(ctx) and not is_struct(ctx) do
    for {k, v} <- ctx,
        is_atom(k) or is_binary(k),
        is_binary(v) or is_atom(v) or is_number(v) or is_boolean(v),
        into: %{} do
      {k, v}
    end
  end

  def normalize_context(_), do: %{}

  @doc false
  @spec put_context(term()) :: map()
  def put_context(ctx) do
    normalized = normalize_context(ctx)

    if map_size(normalized) == 0 do
      Process.delete(@context_key)
    else
      Process.put(@context_key, normalized)
    end

    normalized
  end

  @doc false
  @spec merge_context(map() | nil, map()) :: map()
  def merge_context(nil, metadata), do: metadata

  def merge_context(context, metadata) when is_map(context) and map_size(context) == 0,
    do: metadata

  def merge_context(context, metadata) when is_map(context) and is_map(metadata),
    do: Map.merge(context, metadata)

  def merge_context(_, metadata), do: metadata

  defp emit(event, measurements, metadata) do
    :telemetry.execute(event, measurements, merge_context(Process.get(@context_key), metadata))
  end

  @doc false
  @spec start(map()) :: integer()
  def start(metadata) do
    emit(
      [:modbuv, :request, :start],
      %{system_time: System.system_time(:native)},
      metadata
    )

    System.monotonic_time()
  end

  @doc false
  @spec stop(map(), integer(), term(), keyword()) :: :ok
  def stop(metadata, started_at, result, opts \\ []) do
    now = System.monotonic_time()
    stage = Keyword.get(opts, :stage, :response)
    extra_measurements = Keyword.get(opts, :measurements, %{})
    {status, reason, exception_code} = classify(stage, result)

    stop_metadata =
      metadata
      |> Map.put(:stage, stage)
      |> Map.put(:result, status)
      |> Map.put(:reason, reason)
      |> Map.put(:exception_code, exception_code)

    measurements =
      Map.merge(
        %{duration: now - started_at, monotonic_time: now},
        extra_measurements
      )

    emit([:modbuv, :request, :stop], measurements, stop_metadata)
  end

  @doc false
  @spec connect_stop(map(), integer(), :ok | {:ok, term()} | {:error, term()}) :: :ok
  def connect_stop(conn_meta, started_at, result) do
    now = System.monotonic_time()

    {status, reason} =
      case result do
        :ok -> {:ok, nil}
        {:ok, _} -> {:ok, nil}
        {:error, reason} -> {:error, reason}
      end

    metadata =
      conn_meta
      |> Map.put(:result, status)
      |> Map.put(:reason, reason)

    emit(
      [:modbuv, :connection, :connect, :stop],
      %{duration: now - started_at, monotonic_time: now},
      metadata
    )
  end

  @doc false
  @spec connection_closed(map(), term(), non_neg_integer()) :: :ok
  def connection_closed(conn_meta, reason, inflight_count) do
    metadata =
      conn_meta
      |> Map.put(:reason, reason)
      |> Map.put(:inflight_count, inflight_count)

    emit(
      [:modbuv, :connection, :closed],
      %{system_time: System.system_time(:native)},
      metadata
    )
  end

  @doc false
  @spec serial_open_stop(:master | :slave, term(), integer(), :ok | {:error, term()}) :: :ok
  def serial_open_stop(role, tty, started_at, result) do
    now = System.monotonic_time()

    {status, reason, raw_reason} =
      case result do
        :ok -> {:ok, nil, nil}
        {:error, raw} -> {:error, normalize_serial_reason(raw), raw}
      end

    metadata = %{
      transport: :rtu,
      role: role,
      tty: tty,
      result: status,
      reason: reason,
      raw_reason: raw_reason
    }

    emit(
      [:modbuv, :serial, :open, :stop],
      %{duration: now - started_at, monotonic_time: now},
      metadata
    )
  end

  @doc false
  @spec server_listen_stop(
          term(),
          integer(),
          term(),
          integer(),
          :ok | {:error, term()}
        ) :: :ok
  def server_listen_stop(bind_ip, port, fc_map_mode, started_at, result) do
    now = System.monotonic_time()

    {status, reason} =
      case result do
        :ok -> {:ok, nil}
        {:error, reason} -> {:error, reason}
      end

    metadata = %{
      transport: :tcp,
      role: :server,
      bind_ip: bind_ip,
      port: port,
      fc_map_mode: fc_map_mode,
      result: status,
      reason: reason
    }

    emit(
      [:modbuv, :server, :listen, :stop],
      %{duration: now - started_at, monotonic_time: now},
      metadata
    )
  end

  @doc false
  @spec server_request_stop(map(), integer(), term()) :: :ok
  def server_request_stop(metadata, started_at, result) do
    now = System.monotonic_time()
    {status, reason, exception_code} = classify(:response, result)

    stop_metadata =
      metadata
      |> Map.put(:result, status)
      |> Map.put(:reason, reason)
      |> Map.put(:exception_code, exception_code)

    emit(
      [:modbuv, :server, :request, :stop],
      %{duration: now - started_at, monotonic_time: now},
      stop_metadata
    )
  end

  @doc false
  @spec put_registers_stop(
          :tcp | :rtu,
          :server | :slave,
          term(),
          term(),
          term(),
          term(),
          integer(),
          :ok | {:error, term()}
        ) :: :ok
  def put_registers_stop(transport, role, unit, region, start_address, values, started_at, result) do
    now = System.monotonic_time()
    quantity = if is_list(values), do: length(values), else: 0

    {status, reason} =
      case result do
        :ok -> {:ok, nil}
        {:error, reason} -> {:error, reason}
      end

    metadata = %{
      transport: transport,
      role: role,
      unit: unit,
      region: region,
      start_address: start_address,
      quantity: quantity,
      result: status,
      reason: reason
    }

    emit(
      [:modbuv, :model, :put_registers, :stop],
      %{duration: now - started_at, monotonic_time: now, quantity: quantity},
      metadata
    )
  end

  @doc false
  @spec request_metadata(:tcp | :rtu, :client | :master, :passive | :active, tuple(), map()) ::
          map()
  def request_metadata(
        transport,
        role,
        mode,
        {slave, {fc, direction, _width}, address, argument},
        extra \\ %{}
      ) do
    base = %{
      transport: transport,
      role: role,
      mode: mode,
      slave: slave,
      fc: fc,
      start_address: if(is_integer(address), do: address, else: nil),
      quantity: extract_quantity(direction, argument)
    }

    Map.merge(base, extra)
  end

  defp extract_quantity(:r, count) when is_integer(count), do: count
  defp extract_quantity(:w, values) when is_list(values), do: length(values)
  defp extract_quantity(:w, value) when is_integer(value), do: 1
  defp extract_quantity(_direction, _argument), do: nil

  defp classify(:send, {:error, reason}), do: {:error, reason, nil}
  defp classify(_stage, :ok), do: {:ok, nil, nil}
  defp classify(_stage, nil), do: {:ok, nil, nil}
  defp classify(_stage, {:ok, _values}), do: {:ok, nil, nil}
  defp classify(_stage, values) when is_list(values), do: {:ok, nil, nil}
  defp classify(_stage, {:error, :timeout}), do: {:timeout, :timeout, nil}

  defp classify(_stage, {:error, reason}) when reason in @closed_reasons,
    do: {:closed, reason, nil}

  defp classify(_stage, {:error, {:unknown_exception, code}}),
    do: {:exception, {:unknown_exception, code}, code}

  defp classify(_stage, {:error, reason}) do
    case Codec.exception_code(reason) do
      {:ok, code} -> {:exception, reason, code}
      :error -> {:error, reason, nil}
    end
  end

  defp classify(_stage, other), do: {:error, other, nil}

  defp normalize_serial_reason(reason) when reason in [:eacces, :eperm], do: :permission_denied
  defp normalize_serial_reason(reason) when reason in [:enoent, :enxio, :enodev], do: :not_found
  defp normalize_serial_reason(reason) when reason in [:ebusy, :eagain], do: :busy
  defp normalize_serial_reason(reason) when reason in [:einval, :enotty], do: :invalid_device
  defp normalize_serial_reason(reason), do: reason

  @doc "Enables or disables raw frame telemetry for this library at runtime (default: false)."
  def set_raw_frame(enabled) when is_boolean(enabled) do
    :persistent_term.put({__MODULE__, :raw_frame}, enabled)
  end

  @doc "Enables raw frame telemetry while the given local capture process is alive."
  def set_raw_frame_owner(owner) when is_pid(owner) and node(owner) == node() do
    :persistent_term.put({__MODULE__, :raw_frame_owner}, owner)
  end

  def set_raw_frame_owner(nil) do
    :persistent_term.erase({__MODULE__, :raw_frame_owner})
    :ok
  end

  @doc false
  def raw_frame_enabled? do
    :persistent_term.get({__MODULE__, :raw_frame}, false) or
      case :persistent_term.get({__MODULE__, :raw_frame_owner}, nil) do
        nil -> false
        pid -> Process.alive?(pid)
      end
  end

  @doc false
  @spec server_connection_rejected(term(), term(), map() | nil) :: :ok
  def server_connection_rejected(reason, max_children, context \\ nil) do
    metadata = %{
      transport: :tcp,
      role: :server,
      reason: reason,
      max_children: max_children
    }

    emit(
      [:modbuv, :tcp, :server, :connection, :rejected],
      %{count: 1, system_time: System.system_time(:native)},
      merge_context(context, metadata)
    )
  end

  @doc false
  def raw_frame(direction, transport, bytes, context \\ nil) do
    if raw_frame_enabled?() do
      event = [:modbuv, :raw_frame]
      measurements = %{byte_size: byte_size(bytes)}

      metadata = %{
        direction: direction,
        transport: transport,
        bytes: bytes,
        redacted?: false,
        summary: nil
      }

      emit(event, measurements, merge_context(context, metadata))
    end

    :ok
  end

  @doc false
  def raw_rtu_frame(direction, Modbuv.Rtu.Transport.Virtual, bytes, context),
    do: raw_frame(direction, :virtual, bytes, context)

  def raw_rtu_frame(direction, _transport, bytes, context),
    do: raw_frame(direction, :rtu, bytes, context)
end
