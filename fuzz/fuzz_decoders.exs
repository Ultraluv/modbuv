# Protocol decoder, framer, and request callback fuzzing harness.
# Hammers Codec, TCP, RTU, Framer, and CRC decoders with random and mutated binaries.
# Run with: mix run fuzz/fuzz_decoders.exs [iterations]

alias Modbuv.{Codec, CRC, FcMap, RequestCallbacks, Rtu, Tcp}
alias Modbuv.Rtu.Framer

iters = System.argv() |> List.first("500") |> String.to_integer()

fc_map =
  FcMap.merge(%{
    65 => {:w, :bit, :i, :single},
    66 => {:w, :reg, :ir, :multi},
    67 => {:r, :reg, :ir}
  })

unit_fc_maps = %{
  2 => %{65 => {:r, :reg, :hr}},
  3 => %{65 => {:w, :reg, :ir, :multi}}
}

read_reg_frame = {1, {3, :r, :reg}, 0, 2}
read_bit_frame = {1, {1, :r, :bit}, 0, 10}
write_single_frame = {1, {6, :w, :reg}, 0, 42}
write_multi_frame = {1, {16, :w, :reg}, 0, [1, 2]}
{:ok, framer_state} = Framer.init(fc_map: fc_map, unit_fc_maps: unit_fc_maps)

decoders = [
  {:crc, &CRC.crc/1},
  {:codec_parse_req, &Codec.parse_request(1, &1, fc_map)},
  {:codec_parse_res_r_reg, &Codec.parse_response(read_reg_frame, &1)},
  {:codec_parse_res_r_bit, &Codec.parse_response(read_bit_frame, &1)},
  {:codec_parse_res_w_single, &Codec.parse_response(write_single_frame, &1)},
  {:codec_parse_res_w_multi, &Codec.parse_response(write_multi_frame, &1)},
  {:tcp_parse_req, &Tcp.parse_req(&1, fc_map)},
  {:tcp_parse_res, &Tcp.parse_res(read_reg_frame, &1)},
  {:tcp_split_adus, &Tcp.split_adus/1},
  {:rtu_parse_req, &Rtu.parse_req(&1, fc_map)},
  {:rtu_parse_res, &Rtu.parse_res(read_reg_frame, &1)},
  {:rtu_response_length_r, &Rtu.response_length(read_reg_frame, &1)},
  {:rtu_response_length_w, &Rtu.response_length(write_single_frame, &1)},
  {:rtu_framer, &Framer.remove_framing(&1, framer_state)}
]

with_valid_crc = fn payload ->
  crc = CRC.crc(payload)
  <<payload::binary, crc::little-16>>
end

with_mbap_prefix = fn payload ->
  len = min(byte_size(payload), 254)
  <<1::16, 0::16, len::16, payload::binary>>
end

callback_frames = [
  {{1, {1, :r, :bit}, 0, 2}, :c},
  {{1, {2, :r, :bit}, 0, 2}, :i},
  {{1, {3, :r, :reg}, 0, 2}, :hr},
  {{1, {67, :r, :reg}, 0, 2}, :ir},
  {{1, {15, :w, :bit}, 0, [0, 1]}, :c},
  {{1, {65, :w, :bit}, 0, 1}, :i},
  {{1, {6, :w, :reg}, 0, 42}, :hr},
  {{1, {66, :w, :reg}, 0, [1, 2]}, :ir},
  {{2, {65, :r, :reg}, 0, 2}, :hr},
  {{3, {65, :w, :reg}, 0, [1, 2]}, :ir}
]

{:ok, model_pid} = Modbuv.Model.Shared.start_link(%{1 => %{}, 2 => %{}, 3 => %{}})

for i <- 1..iters do
  len = :rand.uniform(128) - 1
  raw = :crypto.strong_rand_bytes(len)

  # Mix purely random binaries with CRC-valid RTU and MBAP-prefixed TCP inputs
  # so deeper parser branches beyond header/CRC checks are also exercised.
  bin =
    case rem(i, 3) do
      0 when byte_size(raw) >= 2 -> with_valid_crc.(raw)
      1 when byte_size(raw) >= 1 -> with_mbap_prefix.(raw)
      _ -> raw
    end

  Enum.each(decoders, fn {name, fun} ->
    try do
      _ = fun.(bin)
    rescue
      e ->
        IO.puts("CRASH in #{name} on #{inspect(bin)}: #{Exception.message(e)}")
        System.halt(1)
    end
  end)

  {{unit, {_fc, direction, width}, _, _} = frame, region} =
    Enum.at(callback_frames, rem(i - 1, length(callback_frames)))

  # Keep the unit and function code valid so mutated bodies reach the configured parser.
  <<_::16, _::16, _::16, ^unit, fc, body::binary>> = Tcp.pack_req(frame, 1)
  offset = :rand.uniform(byte_size(body)) - 1
  {prefix, <<byte, suffix::binary>>} = :erlang.split_binary(body, offset)
  mutated = <<fc, prefix::binary, Bitwise.bxor(byte, :rand.uniform(255)), suffix::binary>>

  unit_map = FcMap.for_unit(fc_map, unit_fc_maps, unit)

  for pdu <- [<<fc, body::binary>>, mutated] do
    _ = Codec.parse_request(unit, pdu, unit_map)
    payload = <<unit, pdu::binary>>
    _ = Tcp.parse_req(with_mbap_prefix.(payload), unit_map)
    rtu = with_valid_crc.(payload)
    _ = Rtu.parse_req(rtu, unit_map)
    _ = Framer.remove_framing(rtu, framer_state)
  end

  max_value = if width == :bit, do: 1, else: 65_535
  value = :rand.uniform(max_value + 1) - 1
  values = [value, max_value - value]

  {callback, expected} =
    case :rand.uniform(8) do
      1 when direction == :r -> {fn _ -> {:ok, values} end, {:ok, values}}
      1 -> {fn _ -> :ok end, {:ok, nil}}
      2 -> {fn _ -> {:error, :illegal_data_address} end, {:error, :eaddr}}
      3 -> {fn _ -> {:error, :illegal_data_value} end, {:error, :einval}}
      4 -> {fn _ -> {:ok, [max_value + 1, value]} end, {:error, :edevice}}
      5 -> {fn _ -> {:ok, [value]} end, {:error, :edevice}}
      6 -> {fn _ -> raw end, {:error, :edevice}}
      7 -> {fn _ -> raise "fuzz callback failure" end, {:error, :edevice}}
      8 -> {fn _ -> :default end, {:error, :eaddr}}
    end

  state = %{model_pid: model_pid, read_callback: callback, write_callback: callback}

  case RequestCallbacks.execute(frame, region, state) do
    ^expected ->
      :ok

    actual ->
      raise "Callback fuzz case #{i} for #{inspect(frame)} returned #{inspect(actual)}, expected #{inspect(expected)}"
  end
end

IO.puts(
  "Fuzzing passed: #{iters} iterations x #{length(decoders)} decoders = #{iters * length(decoders)} random decoder cases, #{iters * 8} seeded decoder cases, and #{iters} callback cases"
)
