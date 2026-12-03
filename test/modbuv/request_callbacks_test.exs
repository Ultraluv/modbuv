defmodule Modbuv.RequestCallbacksTest do
  use ExUnit.Case, async: true

  alias Modbuv.{Codec, CRC, Rtu, Tcp}
  alias Modbuv.Rtu.{Master, Slave, VirtualBus}
  alias Modbuv.Tcp.Server

  @fc_map %{65 => {:w, :bit, :i, :single}, 66 => {:w, :reg, :ir, :multi}}
  @model %{1 => %{{:hr, 20} => 321}, 2 => %{}}

  for transport <- [:tcp, :rtu] do
    @tag transport: transport
    test "#{transport} dispatches synchronous reads and writes for all four regions", %{
      transport: transport
    } do
      owner = self()

      read = fn
        %{address: 20} -> :default
        %{address: 21} -> {:ok, [2]}
        %{region: :c, width: :bit, quantity: count} -> {:ok, List.duplicate(1, count)}
        %{region: :i, width: :bit, quantity: count} -> {:ok, List.duplicate(0, count)}
        %{region: :hr, width: :reg, quantity: count} -> {:ok, List.duplicate(123, count)}
        %{region: :ir, width: :reg, quantity: count} -> {:ok, List.duplicate(456, count)}
      end

      write = fn
        %{address: 20} ->
          :default

        %{address: 21} ->
          {:error, :illegal_data_address}

        request ->
          send(owner, {:write, self(), request})

          receive do
            :continue -> :ok
          after
            2_000 -> {:error, :server_device_failure}
          end
      end

      request = start_transport(transport, read_callback: read, write_callback: write)

      for {fc, width, expected} <- [{1, :bit, 1}, {2, :bit, 0}, {3, :reg, 123}, {4, :reg, 456}] do
        assert request.({1, {fc, :r, width}, 0, 2}) == {:ok, [expected, expected]}
      end

      for {fc, width, region, argument, values} <- [
            {15, :bit, :c, [0, 1], [0, 1]},
            {65, :bit, :i, 1, [1]},
            {6, :reg, :hr, 42, [42]},
            {66, :reg, :ir, [7, 8], [7, 8]}
          ] do
        task = Task.async(fn -> request.({1, {fc, :w, width}, 5, argument}) end)

        assert_receive {:write, callback_pid,
                        %{
                          unit_id: 1,
                          function_code: ^fc,
                          width: ^width,
                          region: ^region,
                          address: 5,
                          quantity: quantity,
                          values: ^values
                        }},
                       1_000

        assert quantity == length(values)
        assert Task.yield(task, 0) == nil
        send(callback_pid, :continue)
        assert Task.await(task) == :ok
      end

      assert request.({1, {1, :r, :bit}, 21, 1}) == {:error, :edevice}
      assert request.({1, {6, :w, :reg}, 21, 77}) == {:error, :eaddr}
      assert request.({1, {66, :w, :reg}, 65_535, [1, 2]}) == {:error, :eaddr}
      refute_received {:write, _, _}
      assert request.({1, {3, :r, :reg}, 20, 1}) == {:ok, [321]}
      assert request.({1, {6, :w, :reg}, 20, 99}) == :ok
      assert request.({1, {3, :r, :reg}, 20, 1}) == {:ok, [99]}
    end
  end

  for transport <- [:tcp, :rtu_raw] do
    @tag transport: transport
    test "#{transport} enforces region read limits before dispatch", %{transport: transport} do
      cases = [
        {68, :bit, :c, 2_000},
        {69, :bit, :i, 2_000},
        {70, :reg, :hr, 125},
        {71, :reg, :ir, 125},
        {3, :bit, :c, 2_000},
        {72, :bit, :hr, 125},
        {73, :reg, :c, 125}
      ]

      owner = self()
      fc_map = Map.new(cases, fn {fc, width, region, _limit} -> {fc, {:r, width, region}} end)

      request =
        start_transport(transport,
          fc_map: fc_map,
          read_callback: fn %{function_code: fc, region: region, quantity: count} ->
            send(owner, {:read, fc, region, count})
            {:ok, List.duplicate(1, count)}
          end
        )

      for {fc, width, region, limit} <- cases do
        assert {:ok, values} = request.({1, {fc, :r, width}, 65_536 - limit, limit})
        assert length(values) == limit
        assert_receive {:read, ^fc, ^region, ^limit}

        assert {:error, :einval} = request.({1, {fc, :r, width}, 0, limit + 1})
        assert {:error, :eaddr} = request.({1, {fc, :r, width}, 65_537 - limit, limit})
        refute_received {:read, _, _, _}
      end
    end
  end

  for transport <- [:tcp, :rtu] do
    @tag transport: transport
    test "#{transport} selects the function-code map by unit before parsing", %{
      transport: transport
    } do
      owner = self()

      request =
        start_transport(transport,
          model: Map.put(@model, 3, %{}),
          unit_fc_maps: %{1 => %{65 => {:r, :reg, :hr}}, 2 => %{65 => {:w, :reg, :ir, :multi}}},
          read_callback: fn
            %{address: 10} -> {:error, :illegal_function}
            %{unit_id: unit, region: :hr} -> {:ok, [unit]}
          end,
          write_callback: fn
            %{address: 10} ->
              {:error, :efun}

            request ->
              send(owner, {:unit_write, request})
              :ok
          end
        )

      assert {:ok, [1]} = request.({1, {65, :r, :reg}, 0, 1})
      assert :ok = request.({2, {65, :w, :reg}, 0, [7, 8]})
      assert_receive {:unit_write, %{unit_id: 2, function_code: 65, region: :ir, values: [7, 8]}}

      assert {:error, :efun} = request.({1, {3, :r, :reg}, 0, 1})
      assert {:error, :efun} = request.({1, {65, :r, :reg}, 10, 1})
      assert {:error, :efun} = request.({2, {65, :w, :reg}, 10, [7, 8]})
      assert {:ok, [3]} = request.({3, {3, :r, :reg}, 0, 1})
      refute_received {:unit_write, _}
    end
  end

  test "RTU broadcasts dispatch only to units with matching entries, even if a callback fails" do
    owner = self()

    request =
      start_transport(:rtu,
        model: Map.merge(@model, %{3 => %{}, 4 => %{}, 5 => %{}}),
        unit_fc_maps: %{
          3 => %{66 => {:r, :reg, :ir}},
          4 => %{66 => {:w, :reg, :hr, :multi}},
          5 => %{}
        },
        write_callback: fn %{unit_id: unit, region: region, values: [7, 8]} ->
          send(owner, {:broadcast, unit, region})
          if unit == 1, do: raise("write failed"), else: :ok
        end
      )

    assert :ok == request.({0, {66, :w, :reg}, 5, [7, 8]})
    assert_receive {:broadcast, 1, :ir}
    assert_receive {:broadcast, 2, :ir}
    refute_receive {:broadcast, _, _}, 100
  end

  defp start_transport(:tcp, opts) do
    {:ok, server} =
      Server.start_link(Keyword.merge([port: 0, model: @model, fc_map: @fc_map], opts))

    port = :sys.get_state(server).port

    fn frame ->
      {:ok, socket} = :gen_tcp.connect({127, 0, 0, 1}, port, [:binary, active: false])
      :ok = :gen_tcp.send(socket, Tcp.pack_req(frame, 1))
      {:ok, <<1::16, 0::16, length::16>> = header} = :gen_tcp.recv(socket, 6, 2_000)
      {:ok, payload} = :gen_tcp.recv(socket, length, 2_000)
      :ok = :gen_tcp.close(socket)

      case Tcp.parse_res(frame, header <> payload) do
        nil -> :ok
        values when is_list(values) -> {:ok, values}
        error -> error
      end
    end
  end

  defp start_transport(:rtu, opts) do
    tty = "virtual:callbacks_#{System.unique_integer([:positive])}"

    {:ok, _slave} =
      Slave.start_link(Keyword.merge([tty: tty, model: @model, fc_map: @fc_map], opts))

    {:ok, master} = Master.start_link(tty: tty, timeout: 2_000)
    &Master.request(master, &1)
  end

  defp start_transport(:rtu_raw, opts) do
    bus = "limits_#{System.unique_integer([:positive])}"
    params = Keyword.merge([tty: "virtual:#{bus}", model: @model], opts)
    {:ok, _slave} = Slave.start_link(params)
    :ok = VirtualBus.attach(bus, self())

    fn {unit, _, _, _} = frame ->
      # Send directly so client-side frame sizing does not reject the oversized request.
      payload = <<unit, Codec.pack_request(frame)::binary>>
      :ok = VirtualBus.broadcast(bus, self(), <<payload::binary, CRC.crc(payload)::little-16>>)
      assert_receive {:virtual_bus_data, _sender, response}, 1_000

      case Rtu.parse_res(frame, response) do
        values when is_list(values) -> {:ok, values}
        error -> error
      end
    end
  end
end
