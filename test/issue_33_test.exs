defmodule Modbuv.Issue33Test do
  use ExUnit.Case, async: false

  alias Modbuv.Model.Shared
  alias Modbuv.Rtu.Slave
  alias Modbuv.Rtu.Transport.Virtual
  alias Modbuv.Tcp.{Client, Server}
  alias Modbuv.Telemetry

  test "Shared.has_unit?/2 checks unit existence in O(1)" do
    large_hr = for addr <- 0..4095, into: %{}, do: {addr, addr}
    model = %{1 => %{hr: large_hr}}
    {:ok, pid} = Shared.start_link(model)
    on_exit(fn -> if Process.alive?(pid), do: Shared.stop(pid) end)

    assert Shared.has_unit?(pid, 1) == true
    assert Shared.has_unit?(pid, 2) == false
    assert Shared.unit_ids(pid) == [1]
  end

  test "Tcp.Server emits [:modbuv, :tcp, :server, :connection, :rejected] when max_children is reached" do
    test_pid = self()
    handler_id = "issue33-rejected-#{System.unique_integer([:positive])}"

    :telemetry.attach(
      handler_id,
      [:modbuv, :tcp, :server, :connection, :rejected],
      fn _event, meas, meta, _ -> send(test_pid, {:rejected, meas, meta}) end,
      nil
    )

    on_exit(fn -> :telemetry.detach(handler_id) end)

    {:ok, server} =
      Server.start_link(
        port: 0,
        model: %{1 => %{hr: %{0 => 123}}},
        sup_opts: [max_children: 1],
        telemetry_context: %{channel_id: "ch-modbus-1"}
      )

    on_exit(fn -> if Process.alive?(server), do: Server.stop(server) end)
    %{port: port} = :sys.get_state(server)

    {:ok, sock1} = :gen_tcp.connect(~c"127.0.0.1", port, [:binary, active: false])
    on_exit(fn -> :gen_tcp.close(sock1) end)

    # Wait until first handler is registered
    Process.sleep(50)

    {:ok, sock2} = :gen_tcp.connect(~c"127.0.0.1", port, [:binary, active: false])
    on_exit(fn -> :gen_tcp.close(sock2) end)

    assert_receive {:rejected, %{count: 1},
                    %{
                      transport: :tcp,
                      role: :server,
                      reason: :max_children,
                      max_children: 1,
                      channel_id: "ch-modbus-1"
                    }},
                   1_000
  end

  test "Tcp.Server.Handler closes connection when max_buffer_bytes is exceeded" do
    {:ok, server} =
      Server.start_link(
        port: 0,
        model: %{1 => %{hr: %{0 => 123}}},
        max_buffer_bytes: 32
      )

    on_exit(fn -> if Process.alive?(server), do: Server.stop(server) end)
    %{port: port} = :sys.get_state(server)

    {:ok, sock} = :gen_tcp.connect(~c"127.0.0.1", port, [:binary, active: false])
    on_exit(fn -> :gen_tcp.close(sock) end)

    # Incomplete MBAP frame declaring length 200 with 40 bytes sent (> 32 max_buffer_bytes)
    payload = <<0, 1, 0, 0, 0, 200>> <> :binary.copy(<<0>>, 40)
    assert :ok = :gen_tcp.send(sock, payload)
    assert {:error, :closed} = :gen_tcp.recv(sock, 0, 1_000)
  end

  test "Tcp.Client emits raw_frame telemetry on invalid MBAP header when enabled" do
    test_pid = self()
    handler_id = "issue33-client-raw-#{System.unique_integer([:positive])}"

    Telemetry.set_raw_frame(true)

    on_exit(fn ->
      Telemetry.set_raw_frame(false)
      :telemetry.detach(handler_id)
    end)

    :telemetry.attach(
      handler_id,
      [:modbuv, :raw_frame],
      fn _event, meas, meta, _ -> send(test_pid, {:raw_frame, meas, meta}) end,
      nil
    )

    {:ok, listen} = :gen_tcp.listen(0, [:binary, active: false, reuseaddr: true])
    {:ok, port} = :inet.port(listen)
    on_exit(fn -> :gen_tcp.close(listen) end)

    bad_header = <<0x00, 0x01, 0x99, 0x99, 0x00, 0x05>>

    server_task =
      Task.async(fn ->
        {:ok, sock} = :gen_tcp.accept(listen, 2_000)
        {:ok, _req} = :gen_tcp.recv(sock, 0, 2_000)
        :gen_tcp.send(sock, bad_header)
        :gen_tcp.close(sock)
      end)

    {:ok, client} = Client.start_link(ip: {127, 0, 0, 1}, tcp_port: port, timeout: 1_000)
    on_exit(fn -> if Process.alive?(client), do: Client.stop(client) end)

    assert :ok = Client.connect(client)
    assert :ok = Client.request(client, {1, {3, :r, :reg}, 0, 1})
    assert {:error, :ebadresp} = Client.confirmation(client)

    assert_receive {:raw_frame, %{byte_size: 6},
                    %{
                      direction: :rx,
                      transport: :tcp,
                      bytes: ^bad_header,
                      decode_error: true,
                      reason: :invalid_mbap_header
                    }},
                   1_000

    Task.await(server_task, 2_000)
  end

  test "Rtu.Slave emits raw_frame telemetry on :ecrc frame when enabled" do
    test_pid = self()
    handler_id = "issue33-rtu-raw-#{System.unique_integer([:positive])}"

    Telemetry.set_raw_frame(true)

    on_exit(fn ->
      Telemetry.set_raw_frame(false)
      :telemetry.detach(handler_id)
    end)

    :telemetry.attach(
      handler_id,
      [:modbuv, :raw_frame],
      fn _event, meas, meta, _ -> send(test_pid, {:raw_frame, meas, meta}) end,
      nil
    )

    {:ok, bus} = Modbuv.Rtu.VirtualBus.start_link()
    on_exit(fn -> if Process.alive?(bus), do: GenServer.stop(bus) end)

    {:ok, slave} =
      Slave.start_link(
        tty: "virtual-issue33-#{System.unique_integer([:positive])}",
        transport: Virtual,
        uart_opts: [bus: bus],
        model: %{1 => %{{:hr, 0} => 42}}
      )

    on_exit(fn -> if Process.alive?(slave), do: Slave.stop(slave) end)

    bad_crc_raw = <<1, 3, 0, 0, 0, 1, 0xFF, 0xFF>>
    send(slave, {:modbuv_transport, "virtual", {:error, :ecrc, bad_crc_raw}})

    assert_receive {:raw_frame, %{byte_size: 8},
                    %{
                      direction: :rx,
                      transport: :virtual,
                      bytes: ^bad_crc_raw,
                      decode_error: true,
                      reason: :ecrc
                    }},
                   1_000
  end
end
