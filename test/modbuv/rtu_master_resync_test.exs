defmodule Modbuv.RtuMasterResyncTest.ReplayTransport do
  @behaviour Modbuv.Rtu.Transport

  @impl true
  def start_link(_opts \\ []), do: Agent.start_link(fn -> :idle end)

  @impl true
  def open(_, _, _), do: :ok

  @impl true
  def close(_), do: :ok

  @impl true
  def stop(pid), do: Agent.stop(pid)

  @impl true
  def configure(_, _), do: :ok

  @impl true
  def flush(_, _direction \\ :receive), do: :ok

  def prepare(pid, tx, chunks), do: Agent.update(pid, fn _ -> {:ready, tx, chunks} end)

  def finished?(pid), do: Agent.get(pid, &(&1 == :done))

  @impl true
  def write(pid, tx) do
    Agent.get_and_update(pid, fn {:ready, ^tx, chunks} -> {:ok, chunks} end)
  end

  @impl true
  def read(pid, remaining) do
    case Agent.get_and_update(pid, fn
           [] -> {:empty, :done}
           [:expire] -> {:expire, :done}
           [{:error, _} = error] -> {error, :done}
           [chunk | rest] -> {chunk, rest}
         end) do
      :empty ->
        {:ok, <<>>}

      :expire ->
        Process.sleep(remaining + 2)
        {:ok, {:partial, <<>>}}

      {:error, _} = error ->
        error

      {:partial, _} = partial ->
        {:ok, partial}

      data ->
        {:ok, data}
    end
  end
end

defmodule Modbuv.RtuMasterResyncTest do
  use ExUnit.Case, async: false

  alias Modbuv.Rtu
  alias Modbuv.Rtu.{Master, VirtualBus}
  alias Modbuv.RtuMasterResyncTest.ReplayTransport

  @req {1, {3, :r, :reg}, 30073, 40}
  @tx Base.decode16!("0103757900288E01")
  @exc Base.decode16!("018302C0F1")
  @prefix <<1, 3, 80>>
  @values [0x0183, 0x02C0, 0xF100] ++ List.duplicate(0, 37)

  def handle_telemetry(event, measurements, metadata, pid) do
    send(pid, {:telemetry, event, measurements, metadata})
  end

  test "recovers valid exception after incomplete header over VirtualBus and reports exact RX/drop telemetry" do
    normal = Rtu.pack_res(@req, @values)
    ambiguous = @prefix <> @exc
    assert String.starts_with?(normal, ambiguous)

    handler_id = "rtu-resync-telemetry-#{System.unique_integer([:positive])}"
    Modbuv.Telemetry.set_raw_frame(true)

    :ok =
      :telemetry.attach_many(
        handler_id,
        [[:modbuv, :request, :stop], [:modbuv, :raw_frame]],
        &__MODULE__.handle_telemetry/4,
        self()
      )

    on_exit(fn ->
      Modbuv.Telemetry.set_raw_frame(false)
      :telemetry.detach(handler_id)
    end)

    name = "rtu-resync-repro-#{System.unique_integer([:positive])}"
    {:ok, bus} = VirtualBus.get_or_start(name)
    :ok = VirtualBus.attach(bus, self())

    {:ok, master} =
      Master.start_link(
        tty: "virtual:" <> name,
        timeout: 150,
        active: false
      )

    try do
      # 1. Plain exception
      assert {:error, :eaddr} = send_and_inject(master, bus, @exc)
      assert_receive {:telemetry, [:modbuv, :raw_frame], _, %{direction: :rx, bytes: @exc}}, 500

      assert_receive {:telemetry, [:modbuv, :request, :stop], %{dropped_bytes: 0, crc_errors: 0},
                      %{result: :exception, reason: :eaddr}},
                     500

      # 2. Incomplete 3-byte header + valid 5-byte exception
      assert {:error, :eaddr} = send_and_inject(master, bus, ambiguous)
      assert_receive {:telemetry, [:modbuv, :raw_frame], _, %{direction: :rx, bytes: @exc}}, 500

      assert_receive {:telemetry, [:modbuv, :request, :stop], %{dropped_bytes: 3, crc_errors: 0},
                      %{result: :exception, reason: :eaddr}},
                     500

      # 3. Full 85-byte normal response split 8 + 77 bytes (must NOT prematurely return exception)
      <<head::binary-size(8), tail::binary>> = normal

      task = Task.async(fn -> Master.request(master, @req) end)
      assert_receive {:virtual_bus_data, _, @tx}, 1_000
      :ok = VirtualBus.broadcast(bus, self(), head)
      Process.sleep(20)
      :ok = VirtualBus.broadcast(bus, self(), tail)

      assert {:ok, @values} = Task.await(task, 2_000)

      assert_receive {:telemetry, [:modbuv, :raw_frame], _, %{direction: :rx, bytes: ^normal}},
                     500

      assert_receive {:telemetry, [:modbuv, :request, :stop], %{dropped_bytes: 0, crc_errors: 0},
                      %{result: :ok, reason: nil}},
                     500
    after
      Master.stop(master)
      VirtualBus.detach(bus, self())
      GenServer.stop(bus)
    end
  end

  test "passes all paired 8/85-byte overlap splits, boundary cases, and fixed-seed multi-FC replay in passive and active modes" do
    normal = Rtu.pack_res(@req, @values)
    ambiguous = @prefix <> @exc
    ^ambiguous = binary_part(normal, 0, 8)

    :rand.seed(:exsss, {30073, 17, 40})

    fixed =
      for {name, data, expected} <- [
            {:exception, @exc, {:error, :eaddr}},
            {:prefixed, ambiguous, {:error, :eaddr}},
            {:normal, normal, {:ok, @values}},
            {:truncated, binary_part(normal, 0, 7), {:error, :timeout}}
          ],
          chunks <- partitions(data),
          do: {name, @req, chunks, expected}

    overlap = overlap_cases(ambiguous, normal)

    :rand.seed(:exsss, {30073, 85, 8})
    generated = for i <- 1..200, do: generate(i)

    cases = fixed ++ overlap ++ generated

    for active <- [false, true] do
      {:ok, master} =
        Master.start_link(
          tty: "replay",
          transport: ReplayTransport,
          active: active,
          timeout: 100
        )

      transport = Master.state(master).uart_pid

      try do
        for {{name, req, chunks, expected}, index} <- Enum.with_index(cases, 1) do
          tx = if req == @req, do: @tx, else: Rtu.pack_req(req)
          :ok = ReplayTransport.prepare(transport, tx, chunks)
          actual = request(master, active, req)

          assert actual == expected,
                 "active=#{active} case=#{index} (#{name}) req=#{inspect(req)} expected=#{inspect(expected)} got=#{inspect(actual)}"

          if must_finish?(name, expected) do
            assert ReplayTransport.finished?(transport),
                   "active=#{active} case=#{index} (#{name}) returned prematurely before deadline/EOF"
          end
        end
      after
        Master.stop(master)
      end
    end
  end

  defp send_and_inject(master, bus, bytes) do
    task = Task.async(fn -> Master.request(master, @req) end)
    assert_receive {:virtual_bus_data, _, @tx}, 1_000
    :ok = VirtualBus.broadcast(bus, self(), bytes)
    Task.await(task, 2_000)
  end

  defp must_finish?(name, expected) do
    name in [
      :prefixed,
      :masked,
      :partial,
      :deadline,
      :multiple_headers,
      :first_valid,
      :first_valid_reversed,
      :skip_invalid,
      :one_short,
      :io_error
    ] or expected == {:error, :timeout}
  end

  defp all_splits(<<byte>>), do: [[<<byte>>]]

  defp all_splits(<<byte, rest::binary>>) do
    for [first | tail] = chunks <- all_splits(rest),
        parts <- [[<<byte>> | chunks], [<<byte, first::binary>> | tail]],
        do: parts
  end

  defp overlap_cases(ambiguous, normal) do
    <<^ambiguous::binary-size(8), rest::binary>> = normal
    timeout = {:error, :timeout}
    address = {:error, :eaddr}
    busy = Rtu.pack_exception(1, 3, :sbusy)
    wrong = Rtu.pack_exception(2, 3, :eaddr) <> Rtu.pack_exception(1, 4, :eaddr)
    <<a, b, tail::binary>> = @exc

    paired =
      for chunks <- all_splits(ambiguous),
          {name, input, result} <- [
            {:masked, chunks, address},
            {:completed, chunks ++ [rest], {:ok, @values}}
          ],
          do: {name, @req, input, result}

    paired ++
      [
        {:partial, @req, [@prefix, {:partial, @exc}], address},
        {:deadline, @req, [ambiguous, :expire], address},
        {:io_error, @req, [ambiguous, {:error, :eintr}], {:error, :eintr}},
        {:multiple_headers, @req, [:binary.copy(@prefix, 26), @exc], address},
        {:first_valid, @req, [ambiguous <> busy], address},
        {:first_valid_reversed, @req, [@prefix <> busy, @exc], {:error, :sbusy}},
        {:skip_invalid, @req, [@prefix <> wrong <> corrupt(@exc), busy], {:error, :sbusy}},
        {:invalid_only, @req, [@prefix <> wrong <> corrupt(@exc)], timeout},
        {:interleaved, @req, [@prefix, <<a, b, 255>>, tail], timeout},
        {:one_short, @req, [binary_part(normal, 0, 84)], address},
        {:bad_outer_crc, @req, [corrupt(normal)], address},
        {:no_inner_frame, @req, [binary_part(Rtu.pack_res(@req, List.duplicate(0, 40)), 0, 84)],
         timeout},
        {:full_after_prefix, @req, [@prefix, normal], {:ok, @values}}
      ]
  end

  defp corrupt(bytes) do
    {head, <<last>>} = :erlang.split_binary(bytes, byte_size(bytes) - 1)
    head <> <<Bitwise.bxor(last, 1)>>
  end

  defp generate(i) do
    {fc, direction, width, arg, length} =
      case rem(i, 10) do
        0 ->
          {5, :w, :bit, 1, 8}

        1 ->
          {6, :w, :reg, 123, 8}

        2 ->
          {15, :w, :bit, [1], 8}

        3 ->
          {16, :w, :reg, [123], 8}

        4 ->
          {21, :w, :reg, [123, 456], 8}

        n when n in [5, 6] ->
          count = Enum.random(25..2000)
          {n - 4, :r, :bit, count, 5 + div(count + 7, 8)}

        n ->
          count = Enum.random(2..125)
          {Enum.at([3, 4, 20], n - 7), :r, :reg, count, 5 + count * 2}
      end

    req = {1, {fc, direction, width}, 30073, arg}
    header = if direction == :r, do: <<1, fc, length - 5>>, else: <<1, fc>>
    reason = Enum.random([:efun, :eaddr, :einval, :sbusy])
    exc = Rtu.pack_exception(1, fc, reason)
    gap_size = Enum.random(0..(length - byte_size(header) - 6))
    gap = for _ <- 1..gap_size//1, into: <<>>, do: <<:rand.uniform(254) + 1>>
    prefix = noise() <> header <> gap

    case rem(div(i - 1, 10), 3) do
      0 -> {:valid, req, split(prefix <> exc), {:error, reason}}
      1 -> {:bad_crc, req, split(prefix <> corrupt(exc)), {:error, :timeout}}
      2 -> {:missing_crc, req, split(prefix <> binary_part(exc, 0, 4)), {:error, :timeout}}
    end
  end

  defp partitions(data) do
    cuts = for i <- 1..(byte_size(data) - 1), do: Tuple.to_list(:erlang.split_binary(data, i))
    [[data], :binary.bin_to_list(data) |> Enum.map(&<<&1>>)] ++ cuts
  end

  defp noise do
    for _ <- 1..:rand.uniform(12), into: <<>>, do: <<:rand.uniform(254) + 1>>
  end

  defp split(<<>>), do: []

  defp split(data) do
    {head, tail} = :erlang.split_binary(data, :rand.uniform(min(17, byte_size(data))))
    [head | split(tail)]
  end

  defp request(master, false, req), do: Master.request(master, req)

  defp request(master, true, req) do
    :ok = Master.request(master, req)

    receive do
      {:modbuv_rtu, {:slave_response, ^req, values}} -> {:ok, values}
      {:modbuv_rtu, {:slave_error, ^req, reason}} -> {:error, reason}
    after
      2_000 -> raise "no active-mode notification"
    end
  end
end
