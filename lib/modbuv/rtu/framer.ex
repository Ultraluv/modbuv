defmodule Modbuv.Rtu.Framer do
  @moduledoc """
  Circuits.UART framer for Modbus RTU slave traffic. It accumulates bytes,
  derives the expected length from the fc_map, validates CRC, and resyncs
  byte-by-byte when a candidate is invalid.
  """

  @behaviour Circuits.UART.Framing

  alias Modbuv.{CRC, FcMap}

  defstruct buffer: <<>>, fc_map: %{}, unit_fc_maps: %{}

  @impl true
  def init(args) do
    {:ok,
     %__MODULE__{
       fc_map: Keyword.get(args, :fc_map, FcMap.default()),
       unit_fc_maps: Keyword.get(args, :unit_fc_maps, %{})
     }}
  end

  @impl true
  def add_framing(data, state), do: {:ok, data, state}

  @impl true
  def remove_framing(data, state) do
    {emitted, buffer} = scan(state.buffer <> data, state, [])
    new_state = %{state | buffer: buffer}

    case emitted do
      [] -> {:in_frame, [], new_state}
      terms -> {:ok, Enum.reverse(terms), new_state}
    end
  end

  @impl true
  def frame_timeout(%__MODULE__{buffer: <<>>} = state) do
    {:ok, [], %{state | buffer: <<>>}}
  end

  def frame_timeout(state) do
    {:ok, [{:partial, state.buffer}], %{state | buffer: <<>>}}
  end

  @impl true
  def flush(direction, %__MODULE__{} = state) when direction in [:receive, :both] do
    %{state | buffer: <<>>}
  end

  def flush(_direction, state), do: state

  defp scan(<<>>, _state, acc), do: {acc, <<>>}

  defp scan(<<_unit, fc, _::binary>> = buffer, state, acc)
       when fc == 0 or fc >= 128 do
    scan(drop_one(buffer), state, acc)
  end

  defp scan(<<unit, fc, _::binary>> = buffer, state, acc) do
    unit_map = FcMap.for_unit(state.fc_map, state.unit_fc_maps, unit)
    entry = Map.get(unit_map, fc, Map.get(state.fc_map, fc))

    case frame_length(fc, buffer, entry) do
      {:ok, length} ->
        if byte_size(buffer) < length do
          {acc, buffer}
        else
          candidate = binary_part(buffer, 0, length)
          rest = binary_part(buffer, length, byte_size(buffer) - length)

          if crc_ok?(candidate) do
            scan(rest, state, [candidate | acc])
          else
            acc =
              if Map.has_key?(unit_map, fc),
                do: [{:error, :ecrc, candidate} | acc],
                else: acc

            scan(drop_one(buffer), state, acc)
          end
        end

      :more ->
        {acc, buffer}

      :error ->
        scan(drop_one(buffer), state, acc)
    end
  end

  defp scan(buffer, _state, acc), do: {acc, buffer}

  defp frame_length(_fc, buffer, {:w, _width, _region, :multi}),
    do: multi_write_length(buffer)

  defp frame_length(fc, buffer, nil) when fc in [15, 16], do: multi_write_length(buffer)
  defp frame_length(_fc, _buffer, _entry), do: {:ok, 8}

  defp multi_write_length(<<_unit, _fc, _address::16, _count::16, byte_count, _::binary>>) do
    total = 9 + byte_count
    if total <= 256, do: {:ok, total}, else: :error
  end

  defp multi_write_length(_buffer), do: :more

  defp crc_ok?(candidate) when byte_size(candidate) >= 4 do
    size = byte_size(candidate) - 2
    payload = binary_part(candidate, 0, size)
    <<lo, hi>> = binary_part(candidate, size, 2)
    CRC.crc(payload) == lo + hi * 256
  end

  defp crc_ok?(_candidate), do: false

  defp drop_one(<<_byte, rest::binary>>), do: rest
  defp drop_one(<<>>), do: <<>>
end
