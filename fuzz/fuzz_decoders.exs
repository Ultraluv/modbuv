# Protocol decoder and framer fuzzing harness.
# Hammers Codec, TCP, RTU, Framer, and CRC decoders with random and mutated binaries.
# Run with: mix run fuzz/fuzz_decoders.exs [iterations]

alias Modbuv.{Codec, CRC, FcMap, Rtu, Tcp}
alias Modbuv.Rtu.Framer

iters = System.argv() |> List.first("500") |> String.to_integer()

fc_map = FcMap.default()
read_reg_frame = {1, {3, :r, :reg}, 0, 2}
read_bit_frame = {1, {1, :r, :bit}, 0, 10}
write_single_frame = {1, {6, :w, :reg}, 0, 42}
write_multi_frame = {1, {16, :w, :reg}, 0, [1, 2]}
{:ok, framer_state} = Framer.init(fc_map: fc_map)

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
end

IO.puts(
  "Fuzzing passed: #{iters} iterations x #{length(decoders)} decoders = #{iters * length(decoders)} fuzz cases with 0 crashes!"
)
