defmodule Modbuv.TelemetryTest.FakeUART do
  use GenServer

  def start_link(response), do: GenServer.start_link(__MODULE__, response)

  @impl true
  def init(response), do: {:ok, %{response: response}}

  @impl true
  def handle_call({:flush, _direction}, _from, state), do: {:reply, :ok, state}

  def handle_call({:write, _data, _timeout}, _from, state), do: {:reply, :ok, state}

  def handle_call({:read, _timeout}, _from, %{response: response} = state) do
    reply = if response == nil, do: {:ok, ""}, else: {:ok, response}
    {:reply, reply, %{state | response: nil}}
  end

  def handle_call(:close, _from, state), do: {:reply, :ok, state}
  def handle_call(_message, _from, state), do: {:reply, :ok, state}
end

defmodule Modbuv.TelemetryTest.FailingOpenTransport do
  @behaviour Modbuv.Rtu.Transport

  @impl true
  def start_link(_opts \\ []), do: Agent.start_link(fn -> :ok end)

  @impl true
  def open(_pid, "/dev/no-perm", _opts), do: {:error, :eacces}
  def open(_pid, "/dev/missing", _opts), do: {:error, :enoent}
  def open(_pid, "/dev/busy", _opts), do: {:error, :ebusy}
  def open(_pid, _tty, _opts), do: :ok

  @impl true
  def close(_pid), do: :ok

  @impl true
  def write(_pid, _data), do: {:error, :ebadf}

  @impl true
  def read(_pid, _timeout), do: {:error, :ebadf}

  @impl true
  def flush(_pid, _direction \\ :receive), do: :ok

  @impl true
  def configure(_pid, _opts), do: :ok

  @impl true
  def stop(pid), do: Agent.stop(pid)
end

defmodule Modbuv.TelemetryTest do
  use ExUnit.Case, async: false

  alias Modbuv.Rtu
  alias Modbuv.Rtu.{Master, Slave, VirtualBus}
  alias Modbuv.Tcp.{Client, Server}

  @model %{1 => %{{:hr, 0} => 10, {:hr, 1} => 11, {:hr, 10} => 20, {:hr, 11} => 21}}

  def handle_event(event, measurements, metadata, pid) do
    send(pid, {:telemetry, event, measurements, metadata})
  end

  defp attach(events) do
    id = "modbuv-telemetry-#{System.unique_integer([:positive])}"
    :ok = :telemetry.attach_many(id, events, &__MODULE__.handle_event/4, self())
    on_exit(fn -> :telemetry.detach(id) end)
  end

  defp server do
    {:ok, pid} = Server.start_link(port: 0, model: @model)
    {pid, :sys.get_state(pid).port}
  end

  defp client(port, extra) do
    params =
      Keyword.merge(
        [ip: {127, 0, 0, 1}, tcp_port: port, timeout: 1_000, active: false],
        extra
      )

    {:ok, pid} = Client.start_link(params)
    :ok = Client.connect(pid)
    pid
  end

  test "TCP client passive request emits start and stop with RTT, range, and correlation fields" do
    attach([[:modbuv, :request, :start], [:modbuv, :request, :stop]])
    {server, port} = server()
    c = client(port, connection_id: "plc-1")

    assert :ok = Client.request(c, {1, {3, :r, :reg}, 0, 2})

    assert_receive {:telemetry, [:modbuv, :request, :start], start_measurements, start_metadata}
    assert is_integer(start_measurements.system_time)

    assert start_metadata == %{
             transport: :tcp,
             role: :client,
             mode: :passive,
             slave: 1,
             fc: 3,
             start_address: 0,
             quantity: 2,
             connection_id: "plc-1",
             transaction_id: 0
           }

    assert {:ok, [10, 11]} = Client.confirmation(c)

    assert_receive {:telemetry, [:modbuv, :request, :stop], stop_measurements, stop_metadata}
    assert is_integer(stop_measurements.duration)
    assert stop_measurements.duration >= 0
    assert is_integer(stop_measurements.monotonic_time)

    assert stop_metadata == %{
             transport: :tcp,
             role: :client,
             mode: :passive,
             slave: 1,
             fc: 3,
             start_address: 0,
             quantity: 2,
             connection_id: "plc-1",
             transaction_id: 0,
             stage: :response,
             result: :ok,
             reason: nil,
             exception_code: nil
           }

    :ok = Client.stop(c)
    :ok = Server.stop(server)
  end

  test "TCP client distinguishes connection refused, send failure, timeout, and Modbus exception" do
    attach([
      [:modbuv, :connection, :connect, :stop],
      [:modbuv, :connection, :closed],
      [:modbuv, :request, :start],
      [:modbuv, :request, :stop]
    ])

    # 1. Connection refused
    {:ok, closed_listen} =
      :gen_tcp.listen(0, [:binary, packet: :raw, active: false, reuseaddr: true])

    {:ok, dead_port} = :inet.port(closed_listen)
    :gen_tcp.close(closed_listen)

    {:ok, c_refused} =
      Client.start_link(
        ip: {127, 0, 0, 1},
        tcp_port: dead_port,
        timeout: 200,
        connection_id: "conn-refused"
      )

    assert {:error, :econnrefused} = Client.connect(c_refused)

    assert_receive {:telemetry, [:modbuv, :connection, :connect, :stop], conn_meas, conn_meta},
                   500

    assert conn_meas.duration >= 0
    assert conn_meta.transport == :tcp
    assert conn_meta.role == :client
    assert conn_meta.connection_id == "conn-refused"
    assert conn_meta.host == {127, 0, 0, 1}
    assert conn_meta.port == dead_port
    assert conn_meta.result == :error
    assert conn_meta.reason == :econnrefused
    Client.stop(c_refused)

    # 2. Send failure (socket closed before send while client still thinks it is connected)
    {:ok, listen} = :gen_tcp.listen(0, [:binary, packet: :raw, active: false, reuseaddr: true])
    {:ok, port} = :inet.port(listen)
    c_send = client(port, timeout: 200, connection_id: "conn-send-fail")
    {:ok, server_sock} = :gen_tcp.accept(listen)

    assert_receive {:telemetry, [:modbuv, :connection, :connect, :stop], _,
                    %{connection_id: "conn-send-fail", result: :ok, reason: nil}},
                   500

    # Force client's underlying socket closed to trigger :gen_tcp.send error
    :gen_tcp.close(:sys.get_state(c_send).socket)
    assert {:error, :closed} = Client.request(c_send, {1, {3, :r, :reg}, 0, 1})

    assert_receive {:telemetry, [:modbuv, :request, :start], _,
                    %{connection_id: "conn-send-fail"}},
                   500

    assert_receive {:telemetry, [:modbuv, :request, :stop], _,
                    %{
                      connection_id: "conn-send-fail",
                      stage: :send,
                      result: :error,
                      reason: :closed,
                      exception_code: nil
                    }},
                   500

    assert_receive {:telemetry, [:modbuv, :connection, :closed], _,
                    %{
                      connection_id: "conn-send-fail",
                      reason: {:send_error, :closed},
                      inflight_count: 0
                    }},
                   500

    :gen_tcp.close(server_sock)
    Client.stop(c_send)

    # 3. Slave does not respond (timeout) -> stage: :response, result: :timeout
    c_timeout = client(port, timeout: 100, connection_id: "conn-timeout")
    {:ok, silent_sock} = :gen_tcp.accept(listen)

    assert :ok = Client.request(c_timeout, {1, {3, :r, :reg}, 0, 1})
    assert {:error, :timeout} = Client.confirmation(c_timeout)

    assert_receive {:telemetry, [:modbuv, :request, :stop], meas,
                    %{
                      connection_id: "conn-timeout",
                      stage: :response,
                      result: :timeout,
                      reason: :timeout,
                      exception_code: nil
                    }},
                   500

    assert meas.duration >= 0
    :gen_tcp.close(silent_sock)
    :gen_tcp.close(listen)
    Client.stop(c_timeout)

    # 4. Modbus exception response -> stage: :response, result: :exception, exception_code: 2
    {s, s_port} = server()
    c_exc = client(s_port, timeout: 500, connection_id: "conn-exc")

    assert :ok = Client.request(c_exc, {1, {3, :r, :reg}, 99, 1})
    assert {:error, :eaddr} = Client.confirmation(c_exc)

    assert_receive {:telemetry, [:modbuv, :request, :stop], _,
                    %{
                      connection_id: "conn-exc",
                      stage: :response,
                      result: :exception,
                      reason: :eaddr,
                      exception_code: 2
                    }},
                   500

    Client.stop(c_exc)
    Server.stop(s)
  end

  test "distinguishes two requests to same slave and FC by start_address, quantity, and transaction_id" do
    attach([[:modbuv, :request, :start], [:modbuv, :request, :stop]])
    {s, port} = server()
    c = client(port, connection_id: "gw-1")

    assert :ok = Client.request(c, {1, {3, :r, :reg}, 0, 2})
    assert {:ok, [10, 11]} = Client.confirmation(c)

    assert :ok = Client.request(c, {1, {3, :r, :reg}, 10, 2})
    assert {:ok, [20, 21]} = Client.confirmation(c)

    assert_receive {:telemetry, [:modbuv, :request, :stop], _, meta1}, 500
    assert_receive {:telemetry, [:modbuv, :request, :stop], _, meta2}, 500

    assert meta1.slave == 1 and meta1.fc == 3
    assert meta2.slave == 1 and meta2.fc == 3
    assert meta1.start_address == 0 and meta1.quantity == 2 and meta1.transaction_id == 0
    assert meta2.start_address == 10 and meta2.quantity == 2 and meta2.transaction_id == 1
    assert meta1.connection_id == "gw-1" and meta2.connection_id == "gw-1"

    Client.stop(c)
    Server.stop(s)
  end

  test "late response after timeout or subsequent disconnect emits only one terminal event per request" do
    attach([[:modbuv, :request, :stop], [:modbuv, :connection, :closed]])
    {:ok, listen} = :gen_tcp.listen(0, [:binary, packet: :raw, active: false, reuseaddr: true])
    {:ok, port} = :inet.port(listen)

    c = client(port, timeout: 80, connection_id: "conn-single-stop")
    {:ok, sock} = :gen_tcp.accept(listen)

    # Request 0 times out -> emits exactly one :timeout stop
    assert :ok = Client.request(c, {1, {3, :r, :reg}, 0, 1})
    assert {:error, :timeout} = Client.confirmation(c)

    assert_receive {:telemetry, [:modbuv, :request, :stop], _,
                    %{transaction_id: 0, result: :timeout}},
                   500

    # Request 1 is sent; server replies with stale transid 0 then valid transid 1
    assert :ok = Client.request(c, {1, {3, :r, :reg}, 10, 1})
    :ok = :gen_tcp.send(sock, Modbuv.Tcp.pack_res({1, {3, :r, :reg}, 0, 1}, [99], 0))
    :ok = :gen_tcp.send(sock, Modbuv.Tcp.pack_res({1, {3, :r, :reg}, 10, 1}, [20], 1))
    assert {:ok, [20]} = Client.confirmation(c)

    assert_receive {:telemetry, [:modbuv, :request, :stop], _, %{transaction_id: 1, result: :ok}},
                   500

    # Closing the connection afterward must NOT emit a duplicate stop for transid 0 or 1
    assert :ok = Client.close(c)

    assert_receive {:telemetry, [:modbuv, :connection, :closed], _,
                    %{connection_id: "conn-single-stop", reason: :local_close, inflight_count: 0}},
                   500

    refute_receive {:telemetry, [:modbuv, :request, :stop], _, _}, 50

    :gen_tcp.close(sock)
    :gen_tcp.close(listen)
    Client.stop(c)
  end

  test "TCP active mode disconnect terminates inflight requests once with :closed" do
    attach([[:modbuv, :request, :stop], [:modbuv, :connection, :closed]])
    {:ok, listen} = :gen_tcp.listen(0, [:binary, packet: :raw, active: false, reuseaddr: true])
    {:ok, port} = :inet.port(listen)

    c = client(port, active: true, d_pid: self(), connection_id: "conn-active-drop")
    {:ok, sock} = :gen_tcp.accept(listen)

    assert :ok = Client.request(c, {1, {3, :r, :reg}, 0, 1})
    assert :ok = Client.request(c, {1, {3, :r, :reg}, 10, 1})

    :gen_tcp.close(sock)

    assert_receive {:telemetry, [:modbuv, :request, :stop], _,
                    %{
                      connection_id: "conn-active-drop",
                      stage: :response,
                      result: :closed,
                      reason: :closed
                    }},
                   500

    assert_receive {:telemetry, [:modbuv, :request, :stop], _,
                    %{
                      connection_id: "conn-active-drop",
                      stage: :response,
                      result: :closed,
                      reason: :closed
                    }},
                   500

    assert_receive {:telemetry, [:modbuv, :connection, :closed], _,
                    %{
                      connection_id: "conn-active-drop",
                      reason: :peer_closed,
                      inflight_count: 2
                    }},
                   500

    :gen_tcp.close(listen)
    Client.stop(c)
  end

  test "TCP client active response emits start and stop" do
    attach([[:modbuv, :request, :start], [:modbuv, :request, :stop]])
    {server, port} = server()
    c = client(port, active: true, d_pid: self(), connection_id: "conn-active")

    assert :ok = Client.request(c, {1, {3, :r, :reg}, 0, 1})

    assert_receive {:telemetry, [:modbuv, :request, :start], _, start_metadata}

    assert start_metadata == %{
             transport: :tcp,
             role: :client,
             mode: :active,
             slave: 1,
             fc: 3,
             start_address: 0,
             quantity: 1,
             connection_id: "conn-active",
             transaction_id: 0
           }

    assert_receive {:modbuv_tcp, {1, {3, :r, :reg}, 0, 1}, [10]}, 1_000

    assert_receive {:telemetry, [:modbuv, :request, :stop], measurements, stop_metadata},
                   1_000

    assert measurements.duration >= 0

    assert stop_metadata == %{
             transport: :tcp,
             role: :client,
             mode: :active,
             slave: 1,
             fc: 3,
             start_address: 0,
             quantity: 1,
             connection_id: "conn-active",
             transaction_id: 0,
             stage: :response,
             result: :ok,
             reason: nil,
             exception_code: nil
           }

    Client.stop(c)
    Server.stop(server)
  end

  test "RTU serial open failure preserves normalized reason while keeping public status :closed" do
    attach([[:modbuv, :serial, :open, :stop]])

    for {tty, expected_reason, expected_raw} <- [
          {"/dev/no-perm", :permission_denied, :eacces},
          {"/dev/missing", :not_found, :enoent},
          {"/dev/busy", :busy, :ebusy}
        ] do
      {:ok, master} =
        Master.start_link(
          tty: tty,
          transport: Modbuv.TelemetryTest.FailingOpenTransport,
          timeout: 50
        )

      assert Master.state(master).status == :closed
      assert {:error, :closed} = Master.request(master, {1, {3, :r, :reg}, 0, 1})

      assert_receive {:telemetry, [:modbuv, :serial, :open, :stop], meas, meta}, 500
      assert meas.duration >= 0
      assert meta.transport == :rtu
      assert meta.role == :master
      assert meta.tty == tty
      assert meta.result == :error
      assert meta.reason == expected_reason
      assert meta.raw_reason == expected_raw

      Master.stop(master)
    end

    {:ok, slave} =
      Slave.start_link(
        tty: "/dev/no-perm",
        model: @model,
        transport: Modbuv.TelemetryTest.FailingOpenTransport
      )

    assert Slave.state(slave).status == :closed

    assert_receive {:telemetry, [:modbuv, :serial, :open, :stop], _,
                    %{
                      transport: :rtu,
                      role: :slave,
                      tty: "/dev/no-perm",
                      result: :error,
                      reason: :permission_denied,
                      raw_reason: :eacces
                    }},
                   500

    Slave.stop(slave)
  end

  test "RTU master request send failure emits start and stop with stage :send" do
    attach([[:modbuv, :request, :start], [:modbuv, :request, :stop]])
    {:ok, master} = Master.start_link(tty: "/dev/null", timeout: 50)
    :sys.replace_state(master, fn state -> %{state | status: :open} end)

    assert {:error, reason} = Master.request(master, {1, {3, :r, :reg}, 0, 1})

    assert_receive {:telemetry, [:modbuv, :request, :start], _, start_metadata}

    assert start_metadata == %{
             transport: :rtu,
             role: :master,
             mode: :passive,
             slave: 1,
             fc: 3,
             start_address: 0,
             quantity: 1,
             tty: "/dev/null"
           }

    assert_receive {:telemetry, [:modbuv, :request, :stop], measurements, stop_metadata}

    assert measurements.duration >= 0

    assert stop_metadata == %{
             transport: :rtu,
             role: :master,
             mode: :passive,
             slave: 1,
             fc: 3,
             start_address: 0,
             quantity: 1,
             tty: "/dev/null",
             stage: :send,
             result: :error,
             reason: reason,
             exception_code: nil
           }

    Master.stop(master)
  end

  test "RTU master records crc_errors and dropped_bytes when bad CRC precedes a valid reply" do
    attach([[:modbuv, :request, :stop]])
    bus_name = :"rtu_crc_diag_#{System.unique_integer([:positive])}"
    tty = "virtual:#{bus_name}"
    :ok = VirtualBus.attach(bus_name, self())

    {:ok, master} = Master.start_link(tty: tty, timeout: 1_000)

    req = {1, {3, :r, :reg}, 0, 2}
    task = Task.async(fn -> Master.request(master, req) end)

    assert_receive {:virtual_bus_data, _sender, _req_adu}, 500

    valid_reply = Rtu.pack_res(req, [10, 11])
    bad_crc_reply = <<1, 3, 4, 0, 10, 0, 11, 0x00, 0x00>>

    VirtualBus.broadcast(bus_name, self(), bad_crc_reply <> valid_reply)

    assert {:ok, [10, 11]} = Task.await(task, 1_000)

    assert_receive {:telemetry, [:modbuv, :request, :stop], measurements, metadata}, 500
    assert measurements.crc_errors >= 1
    assert measurements.dropped_bytes >= 1
    assert metadata.stage == :response
    assert metadata.result == :ok
    assert metadata.reason == nil
    assert metadata.start_address == 0
    assert metadata.quantity == 2

    VirtualBus.detach(bus_name, self())
    Master.stop(master)
  end

  test "RTU master passive success emits stop with :ok" do
    attach([[:modbuv, :request, :start], [:modbuv, :request, :stop]])
    frame = {1, {3, :r, :reg}, 0, 2}
    response = Rtu.pack_res(frame, [10, 11])

    {:ok, master} = Master.start_link(tty: "/dev/null", timeout: 100)
    original_uart = :sys.get_state(master).uart_pid
    {:ok, fake} = Modbuv.TelemetryTest.FakeUART.start_link(response)
    :sys.replace_state(master, fn state -> %{state | uart_pid: fake, status: :open} end)
    Circuits.UART.stop(original_uart)

    assert {:ok, [10, 11]} = Master.request(master, frame)

    assert_receive {:telemetry, [:modbuv, :request, :start], _, start_metadata}

    assert start_metadata == %{
             transport: :rtu,
             role: :master,
             mode: :passive,
             slave: 1,
             fc: 3,
             start_address: 0,
             quantity: 2,
             tty: "/dev/null"
           }

    assert_receive {:telemetry, [:modbuv, :request, :stop], measurements, stop_metadata}

    assert measurements.duration >= 0
    assert measurements.crc_errors == 0
    assert measurements.dropped_bytes == 0

    assert stop_metadata == %{
             transport: :rtu,
             role: :master,
             mode: :passive,
             slave: 1,
             fc: 3,
             start_address: 0,
             quantity: 2,
             tty: "/dev/null",
             stage: :response,
             result: :ok,
             reason: nil,
             exception_code: nil
           }

    Master.stop(master)
  end

  test "RTU master active response emits start and stop" do
    attach([[:modbuv, :request, :start], [:modbuv, :request, :stop]])
    frame = {1, {3, :r, :reg}, 0, 2}
    response = Rtu.pack_res(frame, [10, 11])

    {:ok, master} = Master.start_link(tty: "/dev/null", timeout: 100, active: true)
    original_uart = :sys.get_state(master).uart_pid
    {:ok, fake} = Modbuv.TelemetryTest.FakeUART.start_link(response)
    :sys.replace_state(master, fn state -> %{state | uart_pid: fake, status: :open} end)
    Circuits.UART.stop(original_uart)

    assert :ok = Master.request(master, frame)

    assert_receive {:telemetry, [:modbuv, :request, :start], _, start_metadata}

    assert start_metadata == %{
             transport: :rtu,
             role: :master,
             mode: :active,
             slave: 1,
             fc: 3,
             start_address: 0,
             quantity: 2,
             tty: "/dev/null"
           }

    assert_receive {:modbuv_rtu, {:slave_response, ^frame, [10, 11]}}, 1_000

    assert_receive {:telemetry, [:modbuv, :request, :stop], measurements, stop_metadata},
                   1_000

    assert measurements.duration >= 0
    assert measurements.crc_errors == 0
    assert measurements.dropped_bytes == 0

    assert stop_metadata == %{
             transport: :rtu,
             role: :master,
             mode: :active,
             slave: 1,
             fc: 3,
             start_address: 0,
             quantity: 2,
             tty: "/dev/null",
             stage: :response,
             result: :ok,
             reason: nil,
             exception_code: nil
           }

    Master.stop(master)
  end

  test "TCP server listen, read-only whitelist requests, and put_registers emit telemetry" do
    Process.flag(:trap_exit, true)

    attach([
      [:modbuv, :server, :listen, :stop],
      [:modbuv, :server, :request, :stop],
      [:modbuv, :model, :put_registers, :stop]
    ])

    # 1. Invalid bind_ip emits server:listen:stop with error
    assert {:error, {:invalid_bind_ip, "bad-ip"}} =
             Server.start_link(port: 0, model: @model, bind_ip: "bad-ip")

    assert_receive {:telemetry, [:modbuv, :server, :listen, :stop], meas,
                    %{
                      transport: :tcp,
                      role: :server,
                      bind_ip: "bad-ip",
                      result: :error,
                      reason: {:invalid_bind_ip, "bad-ip"}
                    }},
                   500

    assert meas.duration >= 0

    # 2. Successful bind with fc_map_mode: :replace emits server:listen:stop with :ok
    model = %{1 => %{{:hr, 0} => 10, {:hr, 1} => 11, {:ir, 0} => 200}}

    {:ok, s} =
      Server.start_link(
        port: 0,
        bind_ip: {127, 0, 0, 1},
        model: model,
        fc_map_mode: :replace,
        fc_map: %{3 => {:r, :reg, :hr}, 4 => {:r, :reg, :ir}}
      )

    port = :sys.get_state(s).port

    assert_receive {:telemetry, [:modbuv, :server, :listen, :stop], _,
                    %{
                      transport: :tcp,
                      role: :server,
                      bind_ip: {127, 0, 0, 1},
                      port: ^port,
                      fc_map_mode: :replace,
                      result: :ok,
                      reason: nil
                    }},
                   500

    # 3. put_registers emits model:put_registers:stop on both success and failure
    assert :ok = Server.put_registers(s, 1, :ir, 0, [555])

    assert_receive {:telemetry, [:modbuv, :model, :put_registers, :stop], put_meas,
                    %{
                      transport: :tcp,
                      role: :server,
                      unit: 1,
                      region: :ir,
                      start_address: 0,
                      quantity: 1,
                      result: :ok,
                      reason: nil
                    }},
                   500

    assert put_meas.quantity == 1

    assert {:error, :eaddr} = Server.put_registers(s, 1, :ir, 99, [1])

    assert_receive {:telemetry, [:modbuv, :model, :put_registers, :stop], _,
                    %{
                      transport: :tcp,
                      role: :server,
                      unit: 1,
                      region: :ir,
                      start_address: 99,
                      quantity: 1,
                      result: :error,
                      reason: :eaddr
                    }},
                   500

    # 4. Server request telemetry distinguishes :ok, :exception (:efun), and :exception (:eaddr)
    c = client(port, connection_id: "srv-telem-client")

    assert :ok = Client.request(c, {1, {4, :r, :reg}, 0, 1})
    assert {:ok, [555]} = Client.confirmation(c)

    assert_receive {:telemetry, [:modbuv, :server, :request, :stop], _,
                    %{
                      transport: :tcp,
                      role: :server,
                      slave: 1,
                      fc: 4,
                      start_address: 0,
                      quantity: 1,
                      transaction_id: 0,
                      result: :ok,
                      reason: nil,
                      exception_code: nil
                    }},
                   500

    assert :ok = Client.request(c, {1, {6, :w, :reg}, 0, 999})
    assert {:error, :efun} = Client.confirmation(c)

    assert_receive {:telemetry, [:modbuv, :server, :request, :stop], _,
                    %{
                      transport: :tcp,
                      role: :server,
                      slave: 1,
                      fc: 6,
                      transaction_id: 1,
                      result: :exception,
                      reason: :efun,
                      exception_code: 1
                    }},
                   500

    assert :ok = Client.request(c, {1, {3, :r, :reg}, 99, 1})
    assert {:error, :eaddr} = Client.confirmation(c)

    assert_receive {:telemetry, [:modbuv, :server, :request, :stop], _,
                    %{
                      transport: :tcp,
                      role: :server,
                      slave: 1,
                      fc: 3,
                      start_address: 99,
                      quantity: 1,
                      transaction_id: 2,
                      result: :exception,
                      reason: :eaddr,
                      exception_code: 2
                    }},
                   500

    # 5. RTU Slave put_registers and request handling emit telemetry
    bus = "slave_put_telem_#{System.unique_integer([:positive])}"
    tty = "virtual:#{bus}"

    {:ok, slave} =
      Slave.start_link(
        tty: tty,
        model: model,
        fc_map_mode: :replace,
        fc_map: %{3 => {:r, :reg, :hr}, 4 => {:r, :reg, :ir}}
      )

    {:ok, master} = Master.start_link(tty: tty, timeout: 1_000)

    assert :ok = Slave.put_registers(slave, 1, :hr, 0, [77, 88])

    assert_receive {:telemetry, [:modbuv, :model, :put_registers, :stop], _,
                    %{
                      transport: :rtu,
                      role: :slave,
                      unit: 1,
                      region: :hr,
                      start_address: 0,
                      quantity: 2,
                      result: :ok,
                      reason: nil
                    }},
                   500

    assert {:ok, [77, 88]} = Master.request(master, {1, {3, :r, :reg}, 0, 2})

    assert_receive {:telemetry, [:modbuv, :server, :request, :stop], _,
                    %{
                      transport: :rtu,
                      role: :slave,
                      tty: ^tty,
                      slave: 1,
                      fc: 3,
                      start_address: 0,
                      quantity: 2,
                      result: :ok,
                      reason: nil,
                      exception_code: nil
                    }},
                   500

    assert {:error, :efun} = Master.request(master, {1, {6, :w, :reg}, 0, 99})

    assert_receive {:telemetry, [:modbuv, :server, :request, :stop], _,
                    %{
                      transport: :rtu,
                      role: :slave,
                      tty: ^tty,
                      slave: 1,
                      fc: 6,
                      result: :exception,
                      reason: :efun,
                      exception_code: 1
                    }},
                   500

    Master.stop(master)
    Slave.stop(slave)
    Client.stop(c)
    Server.stop(s)
  end

  test "TCP Client.flush/1 emits :cancelled stop per inflight request and RTU slave emits :ecrc on bad frame" do
    attach([[:modbuv, :request, :stop], [:modbuv, :server, :request, :stop]])

    {:ok, listen} = :gen_tcp.listen(0, [:binary, packet: :raw, active: false, reuseaddr: true])
    {:ok, port} = :inet.port(listen)
    c = client(port, active: true, d_pid: self(), timeout: 5_000, connection_id: "flush-conn")
    {:ok, sock} = :gen_tcp.accept(listen)

    assert :ok = Client.request(c, {1, {3, :r, :reg}, 0, 1})
    assert {:ok, pending} = Client.flush(c)
    assert map_size(pending) == 1

    assert_receive {:telemetry, [:modbuv, :request, :stop], _,
                    %{
                      connection_id: "flush-conn",
                      stage: :response,
                      result: :error,
                      reason: :cancelled
                    }},
                   500

    :gen_tcp.close(sock)
    :gen_tcp.close(listen)
    Client.stop(c)

    # RTU slave bad CRC frame emits server:request:stop with :ecrc
    bus = "slave_ecrc_telem_#{System.unique_integer([:positive])}"
    tty = "virtual:#{bus}"
    {:ok, slave} = Slave.start_link(tty: tty, model: @model)
    send(slave, {:circuits_uart, tty, {:error, :ecrc, <<1, 3, 0, 0, 0, 1, 0, 0>>}})

    assert_receive {:telemetry, [:modbuv, :server, :request, :stop], _,
                    %{
                      transport: :rtu,
                      role: :slave,
                      tty: ^tty,
                      slave: 1,
                      fc: 3,
                      result: :error,
                      reason: :ecrc
                    }},
                   500

    Slave.stop(slave)
  end
end
