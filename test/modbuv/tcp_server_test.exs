defmodule Modbuv.TcpServerTest do
  use ExUnit.Case, async: false
  alias Modbuv.Tcp
  alias Modbuv.Tcp.Server

  @model %{1 => %{{:hr, 0} => 10, {:hr, 1} => 11, {:hr, 2} => 12}}

  defp start_server(extra \\ []) do
    params = Keyword.merge([port: 0, model: @model, timeout: 1_000], extra)
    {:ok, pid} = Server.start_link(params)
    {:ok, pid, :sys.get_state(pid).port}
  end

  defp recv_adu(sock, timeout \\ 1_000) do
    {:ok, header} = :gen_tcp.recv(sock, 6, timeout)
    <<_transid::16, _protocol::16, length::16>> = header
    {:ok, payload} = :gen_tcp.recv(sock, length, timeout)
    header <> payload
  end

  defp raw_request(port, frame, transid) do
    {:ok, sock} = :gen_tcp.connect({127, 0, 0, 1}, port, [:binary, active: false], 1_000)
    :ok = :gen_tcp.send(sock, Tcp.pack_req(frame, transid))
    {:ok, resp} = :gen_tcp.recv(sock, 0, 1_000)
    :gen_tcp.close(sock)
    resp
  end

  test "serves a read and an exception" do
    {:ok, _pid, port} = start_server()
    resp = raw_request(port, {1, {3, :r, :reg}, 0, 2}, 1)
    assert Tcp.parse_res({1, {3, :r, :reg}, 0, 2}, resp) == [10, 11]

    resp = raw_request(port, {1, {3, :r, :reg}, 9, 2}, 2)
    assert Tcp.parse_res({1, {3, :r, :reg}, 9, 2}, resp) == {:error, :eaddr}
  end

  test "update and get_db" do
    {:ok, pid, _port} = start_server()
    assert Server.update(pid, {1, {6, :w, :reg}, 0, 99}) == nil
    assert Server.get_db(pid)[1][{:hr, 0}] == 99
    assert Server.update(pid, {1, {3, :r, :reg}, 0, 1}) == [99]
    assert {:error, :efun} = Server.update(pid, {1, {9, :r, :reg}, 0, 1})
  end

  test "ignores other unit ids and notifies the owner" do
    {:ok, _pid, port} = start_server(active: true)
    {:ok, sock} = :gen_tcp.connect({127, 0, 0, 1}, port, [:binary, active: false], 1_000)
    :ok = :gen_tcp.send(sock, Tcp.pack_req({2, {3, :r, :reg}, 0, 1}, 1))
    assert {:error, :timeout} = :gen_tcp.recv(sock, 0, 200)
    :gen_tcp.close(sock)

    resp = raw_request(port, {1, {3, :r, :reg}, 0, 1}, 2)
    assert Tcp.parse_res({1, {3, :r, :reg}, 0, 1}, resp) == [10]
    assert_receive {:modbuv_tcp, {:server_request, {1, {3, :r, :reg}, 0, 1}}}, 1_000
  end

  test "handles split and coalesced ADUs" do
    {:ok, _pid, port} = start_server()
    {:ok, sock} = :gen_tcp.connect({127, 0, 0, 1}, port, [:binary, active: false], 1_000)
    adu = Tcp.pack_req({1, {3, :r, :reg}, 0, 1}, 1)
    <<a::binary-size(5), b::binary>> = adu
    :ok = :gen_tcp.send(sock, a)
    :ok = :gen_tcp.send(sock, b)
    resp = recv_adu(sock)
    assert Tcp.parse_res({1, {3, :r, :reg}, 0, 1}, resp) == [10]

    two = Tcp.pack_req({1, {3, :r, :reg}, 0, 1}, 2) <> Tcp.pack_req({1, {3, :r, :reg}, 1, 1}, 3)
    :ok = :gen_tcp.send(sock, two)
    r1 = recv_adu(sock)
    r2 = recv_adu(sock)
    assert Tcp.parse_res({1, {3, :r, :reg}, 0, 1}, r1) == [10]
    assert Tcp.parse_res({1, {3, :r, :reg}, 1, 1}, r2) == [11]
    :gen_tcp.close(sock)
  end

  test "update raises in the caller and leaves the server alive" do
    {:ok, pid, _port} = start_server()
    assert_raise ArgumentError, fn -> Server.update(pid, {1, {3, :w, :reg}, 0, 1}) end
    assert Process.alive?(pid)
  end

  test "stop tears down the model agent" do
    {:ok, pid, _port} = start_server()
    model_pid = :sys.get_state(pid).model_pid
    ref = Process.monitor(model_pid)
    assert :ok = Server.stop(pid)
    assert_receive {:DOWN, ^ref, :process, ^model_pid, _reason}, 500
  end

  test "port collision stops cleanly with error" do
    old_trap = Process.flag(:trap_exit, true)

    try do
      {:ok, pid, port} = start_server()
      assert {:error, :eaddrinuse} = Server.start_link(port: port, model: @model)
      :ok = Server.stop(pid)
    after
      Process.flag(:trap_exit, old_trap)
    end
  end

  test "set_fc_map updates mapping at runtime for active connections" do
    {:ok, pid, port} = start_server()
    {:ok, sock} = :gen_tcp.connect({127, 0, 0, 1}, port, [:binary, packet: :raw, active: false])

    # FC 65 is not registered initially -> returns exception 01 (:efun)
    :ok = :gen_tcp.send(sock, Tcp.pack_req({1, {65, :r, :reg}, 0, 1}, 10))
    resp1 = recv_adu(sock)
    assert resp1 == Tcp.pack_exception(1, 65, :efun, 10)

    # Runtime update fc_map
    assert :ok = Server.set_fc_map(pid, %{65 => {:r, :reg, :hr}})

    # Small delay to ensure handler received the broadcast
    Process.sleep(20)

    # Now FC 65 works over the same existing socket
    :ok = :gen_tcp.send(sock, Tcp.pack_req({1, {65, :r, :reg}, 0, 1}, 11))
    resp2 = recv_adu(sock)
    assert Tcp.parse_res({1, {65, :r, :reg}, 0, 1}, resp2) == [10]

    :gen_tcp.close(sock)
    Server.stop(pid)
  end

  test "set_fc_map merges incrementally without dropping existing custom entries" do
    {:ok, pid, _port} = start_server()

    assert :ok = Server.set_fc_map(pid, %{65 => {:r, :reg, :hr}})
    assert :ok = Server.set_fc_map(pid, %{66 => {:r, :reg, :hr}})

    fc_map = GenServer.call(pid, :get_fc_map)
    assert Map.has_key?(fc_map, 65)
    assert Map.has_key?(fc_map, 66)
    assert Map.has_key?(fc_map, 3)

    Server.stop(pid)
  end

  test "notifies parent_pid with server_exception on invalid requests" do
    {:ok, pid, actual_port} = start_server(active: true)

    {:ok, sock} =
      :gen_tcp.connect({127, 0, 0, 1}, actual_port, [:binary, packet: :raw, active: false])

    # Send unregistered function code 99
    bad_req = Tcp.pack_req({1, {99, :r, :reg}, 0, 1}, 42)
    :ok = :gen_tcp.send(sock, bad_req)
    _resp = recv_adu(sock)

    assert_receive {:modbuv_tcp, {:server_exception, ^bad_req, 1, 99, :efun, 42}}, 500

    :gen_tcp.close(sock)
    Server.stop(pid)
  end

  test "binds to specific bind_ip and rejects connections on other local addresses" do
    Process.flag(:trap_exit, true)

    {:ok, pid, port} = start_server(bind_ip: {127, 0, 0, 2})
    assert :sys.get_state(pid).bind_ip == {127, 0, 0, 2}

    # Connection to 127.0.0.2 succeeds
    {:ok, client} =
      Modbuv.Tcp.Client.start_link(ip: {127, 0, 0, 2}, tcp_port: port, timeout: 1_000)

    assert :ok = Modbuv.Tcp.Client.connect(client)
    assert :ok = Modbuv.Tcp.Client.request(client, {1, {3, :r, :reg}, 0, 2})
    assert {:ok, [10, 11]} = Modbuv.Tcp.Client.confirmation(client)
    Modbuv.Tcp.Client.stop(client)

    # Connection to 127.0.0.1 on the same port is refused
    assert {:error, :econnrefused} =
             :gen_tcp.connect({127, 0, 0, 1}, port, [:binary, active: false], 200)

    Server.stop(pid)

    # String IP and 0.0.0.0 are accepted
    {:ok, pid_str, _} = start_server(bind_ip: "127.0.0.1")
    assert :sys.get_state(pid_str).bind_ip == {127, 0, 0, 1}
    Server.stop(pid_str)

    {:ok, pid_any, _} = start_server(bind_ip: {0, 0, 0, 0})
    assert :sys.get_state(pid_any).bind_ip == {0, 0, 0, 0}
    Server.stop(pid_any)

    # Invalid IP format returns explicit error
    assert {:error, {:invalid_bind_ip, "not-an-ip"}} =
             Server.start_link(port: 0, model: @model, bind_ip: "not-an-ip")

    assert {:error, {:invalid_bind_ip, {999, 0, 0, 1}}} =
             Server.start_link(port: 0, model: @model, bind_ip: {999, 0, 0, 1})

    # Unavailable local IP returns OS bind failure reason
    assert {:error, :eaddrnotavail} =
             Server.start_link(port: 0, model: @model, bind_ip: {192, 0, 2, 1})
  end

  test "fc_map_mode: :replace enforces read-only FC03/FC04 whitelist while preserving :eaddr and local put_registers" do
    model = %{
      1 => %{
        {:hr, 0} => 10,
        {:hr, 1} => 11,
        {:ir, 0} => 200,
        {:ir, 1} => 201
      }
    }

    {:ok, pid, port} =
      start_server(
        model: model,
        fc_map_mode: :replace,
        fc_map: %{
          3 => {:r, :reg, :hr},
          4 => {:r, :reg, :ir}
        }
      )

    {:ok, client} =
      Modbuv.Tcp.Client.start_link(ip: {127, 0, 0, 1}, tcp_port: port, timeout: 1_000)

    assert :ok = Modbuv.Tcp.Client.connect(client)

    # FC03 and FC04 read normally
    assert :ok = Modbuv.Tcp.Client.request(client, {1, {3, :r, :reg}, 0, 2})
    assert {:ok, [10, 11]} = Modbuv.Tcp.Client.confirmation(client)

    assert :ok = Modbuv.Tcp.Client.request(client, {1, {4, :r, :reg}, 0, 2})
    assert {:ok, [200, 201]} = Modbuv.Tcp.Client.confirmation(client)

    # FC06 and FC16 return Modbus exception 0x01 (:efun) and do not mutate registers
    assert :ok = Modbuv.Tcp.Client.request(client, {1, {6, :w, :reg}, 0, 999})
    assert {:error, :efun} = Modbuv.Tcp.Client.confirmation(client)

    assert :ok = Modbuv.Tcp.Client.request(client, {1, {16, :w, :reg}, 0, [888, 999]})
    assert {:error, :efun} = Modbuv.Tcp.Client.confirmation(client)

    # Unmapped register on allowed FC03/FC04 returns 0x02 (:eaddr), distinct from :efun
    assert :ok = Modbuv.Tcp.Client.request(client, {1, {3, :r, :reg}, 99, 1})
    assert {:error, :eaddr} = Modbuv.Tcp.Client.confirmation(client)

    assert :ok = Modbuv.Tcp.Client.request(client, {1, {4, :r, :reg}, 99, 1})
    assert {:error, :eaddr} = Modbuv.Tcp.Client.confirmation(client)

    # Verify register values remained unchanged after rejected writes
    assert :ok = Modbuv.Tcp.Client.request(client, {1, {3, :r, :reg}, 0, 2})
    assert {:ok, [10, 11]} = Modbuv.Tcp.Client.confirmation(client)

    # Server.update/2 still enforces fc_map
    assert {:error, :efun} = Server.update(pid, {1, {6, :w, :reg}, 0, 555})

    # Server.put_registers/5 atomically updates :hr and :ir without needing write FCs in fc_map
    assert :ok = Server.put_registers(pid, 1, :hr, 0, [111, 222])
    assert :ok = Server.put_registers(pid, 1, :ir, 0, [333, 444])
    assert {:error, :eaddr} = Server.put_registers(pid, 1, :hr, 1, [777, 888])
    assert {:error, :einval} = Server.put_registers(pid, 1, :c, 0, [1])

    assert :ok = Modbuv.Tcp.Client.request(client, {1, {3, :r, :reg}, 0, 2})
    assert {:ok, [111, 222]} = Modbuv.Tcp.Client.confirmation(client)

    assert :ok = Modbuv.Tcp.Client.request(client, {1, {4, :r, :reg}, 0, 2})
    assert {:ok, [333, 444]} = Modbuv.Tcp.Client.confirmation(client)

    Modbuv.Tcp.Client.stop(client)
    Server.stop(pid)
  end

  test "fc_map_mode: :replace with empty whitelist rejects all function codes" do
    {:ok, pid, port} = start_server(fc_map_mode: :replace, fc_map: %{})

    {:ok, client} =
      Modbuv.Tcp.Client.start_link(ip: {127, 0, 0, 1}, tcp_port: port, timeout: 1_000)

    assert :ok = Modbuv.Tcp.Client.connect(client)

    assert :ok = Modbuv.Tcp.Client.request(client, {1, {3, :r, :reg}, 0, 1})
    assert {:error, :efun} = Modbuv.Tcp.Client.confirmation(client)

    assert :ok = Modbuv.Tcp.Client.request(client, {1, {6, :w, :reg}, 0, 99})
    assert {:error, :efun} = Modbuv.Tcp.Client.confirmation(client)

    Modbuv.Tcp.Client.stop(client)
    Server.stop(pid)
  end

  test "set_fc_map returns error on invalid entry without crashing the server" do
    {:ok, pid, _port} = start_server()

    assert {:error, {:invalid_fc_map, _}} = Server.set_fc_map(pid, %{999 => {:r, :reg, :hr}})
    assert {:error, {:invalid_fc_map_mode, :bogus}} = Server.set_fc_map(pid, %{}, mode: :bogus)
    assert Process.alive?(pid)

    Server.stop(pid)
  end

  test "accept_loop survives max_children limit without crashing server" do
    {:ok, pid, port} = start_server(sup_opts: [max_children: 1])

    {:ok, sock1} = :gen_tcp.connect({127, 0, 0, 1}, port, [:binary, active: false], 1_000)
    # Second connection hits max_children: 1 and is closed gracefully; server stays alive
    {:ok, sock2} = :gen_tcp.connect({127, 0, 0, 1}, port, [:binary, active: false], 1_000)
    assert {:error, :closed} = :gen_tcp.recv(sock2, 0, 500)
    assert Process.alive?(pid)

    # First connection still works normally
    :ok = :gen_tcp.send(sock1, Tcp.pack_req({1, {3, :r, :reg}, 0, 1}, 1))
    assert Tcp.parse_res({1, {3, :r, :reg}, 0, 1}, recv_adu(sock1)) == [10]

    :gen_tcp.close(sock1)
    :gen_tcp.close(sock2)
    Server.stop(pid)
  end

  test "idle client connection is closed after server idle_timeout" do
    {:ok, pid, port} = start_server(idle_timeout: 60)
    {:ok, sock} = :gen_tcp.connect({127, 0, 0, 1}, port, [:binary, active: false], 1_000)

    assert {:error, :closed} = :gen_tcp.recv(sock, 0, 500)
    assert Process.alive?(pid)

    :gen_tcp.close(sock)
    Server.stop(pid)
  end

  test "read_registers callback serves live FC03/FC04 reads once per request without pre-populating model" do
    test_pid = self()

    callback = fn req ->
      send(test_pid, {:read_cb, req})

      case {req.region, req.address, req.quantity} do
        {:hr, 100, 2} -> {:ok, [0x4248, 0x0000]}
        {:ir, 200, 3} -> {:ok, [11, 22, 33]}
        _ -> {:error, :illegal_data_address}
      end
    end

    # Model only declares unit 1 (no register addresses pre-populated)
    {:ok, pid, port} =
      start_server(
        model: %{1 => %{}},
        fc_map_mode: :replace,
        fc_map: %{3 => {:r, :reg, :hr}, 4 => {:r, :reg, :ir}},
        read_registers: callback
      )

    {:ok, client} =
      Modbuv.Tcp.Client.start_link(ip: {127, 0, 0, 1}, tcp_port: port, timeout: 1_000)

    assert :ok = Modbuv.Tcp.Client.connect(client)

    # FC03 read -> single callback invocation, exact word order
    assert :ok = Modbuv.Tcp.Client.request(client, {1, {3, :r, :reg}, 100, 2})
    assert {:ok, [0x4248, 0x0000]} = Modbuv.Tcp.Client.confirmation(client)

    assert_receive {:read_cb,
                    %{unit_id: 1, function_code: 3, region: :hr, address: 100, quantity: 2}},
                   500

    refute_receive {:read_cb, _}, 50

    # FC04 read -> single callback invocation
    assert :ok = Modbuv.Tcp.Client.request(client, {1, {4, :r, :reg}, 200, 3})
    assert {:ok, [11, 22, 33]} = Modbuv.Tcp.Client.confirmation(client)

    assert_receive {:read_cb,
                    %{unit_id: 1, function_code: 4, region: :ir, address: 200, quantity: 3}},
                   500

    # Read-only whitelist: FC06 / FC16 return 0x01 (:efun) and never invoke callback
    assert :ok = Modbuv.Tcp.Client.request(client, {1, {6, :w, :reg}, 100, 99})
    assert {:error, :efun} = Modbuv.Tcp.Client.confirmation(client)
    assert :ok = Modbuv.Tcp.Client.request(client, {1, {16, :w, :reg}, 100, [1, 2]})
    assert {:error, :efun} = Modbuv.Tcp.Client.confirmation(client)
    refute_receive {:read_cb, _}, 50

    Modbuv.Tcp.Client.stop(client)
    Server.stop(pid)
  end

  test "read_registers preserves snapshot consistency under concurrent 2-register updates" do
    {:ok, snap} = Agent.start_link(fn -> {1, 1} end)

    callback = fn %{region: :hr, address: 0, quantity: 2} ->
      {hi, lo} = Agent.get(snap, & &1)
      {:ok, [hi, lo]}
    end

    {:ok, pid, port} =
      start_server(
        model: %{1 => %{}},
        fc_map_mode: :replace,
        fc_map: %{3 => {:r, :reg, :hr}},
        read_registers: callback
      )

    writer =
      Task.async(fn ->
        for n <- 2..200 do
          Agent.update(snap, fn _ -> {n, n} end)
        end
      end)

    {:ok, client} =
      Modbuv.Tcp.Client.start_link(ip: {127, 0, 0, 1}, tcp_port: port, timeout: 1_000)

    assert :ok = Modbuv.Tcp.Client.connect(client)

    for _ <- 1..30 do
      assert :ok = Modbuv.Tcp.Client.request(client, {1, {3, :r, :reg}, 0, 2})
      assert {:ok, [hi, lo]} = Modbuv.Tcp.Client.confirmation(client)
      assert hi == lo
    end

    Task.await(writer)
    Modbuv.Tcp.Client.stop(client)
    Server.stop(pid)
    Agent.stop(snap)
  end

  test "read_registers maps business errors, bad returns, and crashes without breaking the TCP connection" do
    callback = fn req ->
      case req.address do
        0 -> {:ok, [42]}
        1 -> {:error, :illegal_data_address}
        2 -> {:error, :server_device_failure}
        # Wrong length
        3 -> {:ok, [1, 2]}
        # Value out of 16-bit range
        4 -> {:ok, [70_000]}
        # Raises exception
        5 -> raise "boom"
      end
    end

    {:ok, pid, port} =
      start_server(
        model: %{1 => %{{:hr, 2} => 999}},
        read_registers: callback
      )

    {:ok, client} =
      Modbuv.Tcp.Client.start_link(ip: {127, 0, 0, 1}, tcp_port: port, timeout: 1_000)

    assert :ok = Modbuv.Tcp.Client.connect(client)

    # :illegal_data_address -> 0x02 (:eaddr)
    assert :ok = Modbuv.Tcp.Client.request(client, {1, {3, :r, :reg}, 1, 1})
    assert {:error, :eaddr} = Modbuv.Tcp.Client.confirmation(client)

    # :server_device_failure -> 0x04 (:edevice), does NOT fall back to in-memory model value 999
    assert :ok = Modbuv.Tcp.Client.request(client, {1, {3, :r, :reg}, 2, 1})
    assert {:error, :edevice} = Modbuv.Tcp.Client.confirmation(client)

    # Wrong length -> 0x04 (:edevice)
    assert :ok = Modbuv.Tcp.Client.request(client, {1, {3, :r, :reg}, 3, 1})
    assert {:error, :edevice} = Modbuv.Tcp.Client.confirmation(client)

    # Out-of-range value -> 0x04 (:edevice)
    assert :ok = Modbuv.Tcp.Client.request(client, {1, {3, :r, :reg}, 4, 1})
    assert {:error, :edevice} = Modbuv.Tcp.Client.confirmation(client)

    # Raised exception -> 0x04 (:edevice)
    assert :ok = Modbuv.Tcp.Client.request(client, {1, {3, :r, :reg}, 5, 1})
    assert {:error, :edevice} = Modbuv.Tcp.Client.confirmation(client)

    # Same TCP connection still handles subsequent valid request cleanly
    assert :ok = Modbuv.Tcp.Client.request(client, {1, {3, :r, :reg}, 0, 1})
    assert {:ok, [42]} = Modbuv.Tcp.Client.confirmation(client)

    Modbuv.Tcp.Client.stop(client)
    Server.stop(pid)
  end

  test "enforces FC03/FC04 quantity (1..125) and 16-bit address space bounds before calling callback" do
    test_pid = self()

    callback = fn req ->
      send(test_pid, {:cb_called, req.address, req.quantity})
      {:ok, List.duplicate(7, req.quantity)}
    end

    {:ok, pid, port} =
      start_server(
        model: %{1 => %{}},
        fc_map_mode: :replace,
        fc_map: %{3 => {:r, :reg, :hr}, 4 => {:r, :reg, :ir}},
        read_registers: callback
      )

    {:ok, client} =
      Modbuv.Tcp.Client.start_link(ip: {127, 0, 0, 1}, tcp_port: port, timeout: 1_000)

    assert :ok = Modbuv.Tcp.Client.connect(client)

    # 125 registers -> succeeds
    assert :ok = Modbuv.Tcp.Client.request(client, {1, {3, :r, :reg}, 0, 125})
    assert {:ok, vals} = Modbuv.Tcp.Client.confirmation(client)
    assert length(vals) == 125
    assert_receive {:cb_called, 0, 125}, 500

    # 126 and 127 registers -> 0x03 (:einval), callback NOT invoked
    assert :ok = Modbuv.Tcp.Client.request(client, {1, {3, :r, :reg}, 0, 126})
    assert {:error, :einval} = Modbuv.Tcp.Client.confirmation(client)

    assert :ok = Modbuv.Tcp.Client.request(client, {1, {4, :r, :reg}, 0, 127})
    assert {:error, :einval} = Modbuv.Tcp.Client.confirmation(client)

    # 0 registers (raw MBAP packet) -> 0x03 (:einval), callback NOT invoked
    {:ok, sock} = :gen_tcp.connect({127, 0, 0, 1}, port, [:binary, active: false], 1_000)
    raw_zero = <<77::16, 0::16, 6::16, 1::8, 3::8, 0::16, 0::16>>
    :ok = :gen_tcp.send(sock, raw_zero)
    assert <<77::16, 0::16, 3::16, 1::8, 0x83::8, 3::8>> = recv_adu(sock)
    :gen_tcp.close(sock)

    # Address 65535, quantity 1 -> succeeds
    assert :ok = Modbuv.Tcp.Client.request(client, {1, {3, :r, :reg}, 65_535, 1})
    assert {:ok, [7]} = Modbuv.Tcp.Client.confirmation(client)
    assert_receive {:cb_called, 65_535, 1}, 500

    # Address 65535, quantity 2 -> 0x02 (:eaddr), callback NOT invoked
    assert :ok = Modbuv.Tcp.Client.request(client, {1, {3, :r, :reg}, 65_535, 2})
    assert {:error, :eaddr} = Modbuv.Tcp.Client.confirmation(client)

    refute_receive {:cb_called, _, _}, 50

    Modbuv.Tcp.Client.stop(client)
    Server.stop(pid)
  end

  test "unknown_unit: :gateway_target_failed_to_respond returns 0x0B without invoking callback" do
    Process.flag(:trap_exit, true)
    test_pid = self()

    callback = fn req ->
      send(test_pid, {:cb_called, req})
      {:ok, [1]}
    end

    {:ok, pid, port} =
      start_server(
        model: %{1 => %{}},
        read_registers: callback,
        unknown_unit: :gateway_target_failed_to_respond
      )

    {:ok, sock} = :gen_tcp.connect({127, 0, 0, 1}, port, [:binary, active: false], 1_000)
    req = Tcp.pack_req({9, {3, :r, :reg}, 0, 1}, 42)
    :ok = :gen_tcp.send(sock, req)

    # Response preserves transaction ID 42, unit 9, exception FC 0x83, exception code 0x0B (11)
    assert <<42::16, 0::16, 3::16, 9::8, 0x83::8, 0x0B::8>> = recv_adu(sock)
    refute_receive {:cb_called, _}, 50

    :gen_tcp.close(sock)
    Server.stop(pid)

    # Startup validation rejects invalid options
    assert {:error, {:invalid_unknown_unit, :bogus}} =
             Server.start_link(port: 0, model: @model, unknown_unit: :bogus)

    assert {:error, {:invalid_read_registers, :not_a_fun}} =
             Server.start_link(port: 0, model: @model, read_registers: :not_a_fun)
  end

  test "set_fc_map with mode: :replace revokes writes immediately for both existing and new connections" do
    {:ok, pid, port} = start_server()

    {:ok, existing} =
      Modbuv.Tcp.Client.start_link(ip: {127, 0, 0, 1}, tcp_port: port, timeout: 1_000)

    assert :ok = Modbuv.Tcp.Client.connect(existing)

    # Before revocation, FC06 write succeeds on existing connection
    assert :ok = Modbuv.Tcp.Client.request(existing, {1, {6, :w, :reg}, 0, 55})
    assert :ok = Modbuv.Tcp.Client.confirmation(existing)

    # Synchronously switch to read-only whitelist
    assert :ok = Server.set_fc_map(pid, %{3 => {:r, :reg, :hr}}, mode: :replace)

    # Existing connection immediately gets :efun (0x01) on FC06
    assert :ok = Modbuv.Tcp.Client.request(existing, {1, {6, :w, :reg}, 0, 99})
    assert {:error, :efun} = Modbuv.Tcp.Client.confirmation(existing)

    # Newly connected client also immediately sees read-only whitelist
    {:ok, newer} =
      Modbuv.Tcp.Client.start_link(ip: {127, 0, 0, 1}, tcp_port: port, timeout: 1_000)

    assert :ok = Modbuv.Tcp.Client.connect(newer)
    assert :ok = Modbuv.Tcp.Client.request(newer, {1, {6, :w, :reg}, 0, 88})
    assert {:error, :efun} = Modbuv.Tcp.Client.confirmation(newer)
    assert :ok = Modbuv.Tcp.Client.request(newer, {1, {3, :r, :reg}, 0, 1})
    assert {:ok, [55]} = Modbuv.Tcp.Client.confirmation(newer)

    Modbuv.Tcp.Client.stop(existing)
    Modbuv.Tcp.Client.stop(newer)
    Server.stop(pid)
  end

  test "tracks active TCP peer count and invokes connection_callback on connect and disconnect" do
    test_pid = self()

    {:ok, pid, port} =
      start_server(
        connection_callback: fn event, peer ->
          send(test_pid, {:conn_event, event, peer})
        end
      )

    assert 0 = Server.client_count(pid)

    {:ok, client1} =
      Modbuv.Tcp.Client.start_link(ip: {127, 0, 0, 1}, tcp_port: port, timeout: 1_000)

    assert :ok = Modbuv.Tcp.Client.connect(client1)
    assert_receive {:conn_event, :connected, %{ip: {127, 0, 0, 1}, port: _}}, 1_000
    assert 1 = Server.client_count(pid)
    assert [%{ip: {127, 0, 0, 1}, port: _}] = Server.clients(pid)

    {:ok, client2} =
      Modbuv.Tcp.Client.start_link(ip: {127, 0, 0, 1}, tcp_port: port, timeout: 1_000)

    assert :ok = Modbuv.Tcp.Client.connect(client2)
    assert_receive {:conn_event, :connected, %{ip: {127, 0, 0, 1}, port: _}}, 1_000
    assert 2 = Server.client_count(pid)
    assert length(Server.clients(pid)) == 2

    Modbuv.Tcp.Client.stop(client1)
    assert_receive {:conn_event, :disconnected, %{ip: {127, 0, 0, 1}, port: _}}, 1_000
    assert 1 = Server.client_count(pid)

    Modbuv.Tcp.Client.stop(client2)
    assert_receive {:conn_event, :disconnected, %{ip: {127, 0, 0, 1}, port: _}}, 1_000
    assert 0 = Server.client_count(pid)
    assert [] == Server.clients(pid)

    Server.stop(pid)

    Process.flag(:trap_exit, true)

    assert {:error, {:invalid_connection_callback, :bad}} =
             Server.start_link(port: 0, model: @model, connection_callback: :bad)
  end
end
