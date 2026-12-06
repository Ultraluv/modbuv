defmodule Modbuv.TelemetryContextTest do
  use ExUnit.Case, async: false

  alias Modbuv.Rtu
  alias Modbuv.Tcp

  setup do
    id = "modbuv-ctx-#{System.unique_integer([:positive])}"
    parent = self()

    events = [
      [:modbuv, :raw_frame],
      [:modbuv, :connection, :connect, :stop],
      [:modbuv, :request, :start],
      [:modbuv, :request, :stop],
      [:modbuv, :server, :listen, :stop],
      [:modbuv, :server, :request, :stop],
      [:modbuv, :serial, :open, :stop]
    ]

    :ok = :telemetry.attach_many(id, events, &__MODULE__.forward/4, parent)
    on_exit(fn -> :telemetry.detach(id) end)
    :ok
  end

  def forward(event, meas, meta, owner), do: send(owner, {:telemetry, event, meas, meta})

  test "TCP server and client propagate telemetry_context without overwriting native result" do
    {:ok, server} =
      Tcp.Server.start_link(
        model: %{1 => %{{:hr, 0} => 42}},
        port: 0,
        bind_ip: {127, 0, 0, 1},
        telemetry_context: %{channel_id: "srv1", config_revision: 7, result: :spoofed}
      )

    on_exit(fn -> if Process.alive?(server), do: Tcp.Server.stop(server) end)

    assert_receive {:telemetry, [:modbuv, :server, :listen, :stop], _,
                    %{channel_id: "srv1", config_revision: 7, result: :ok, port: port}},
                   1_000

    {:ok, client} =
      Tcp.Client.start_link(
        ip: {127, 0, 0, 1},
        tcp_port: port,
        telemetry_context: %{channel_id: "ch1", config_revision: 3, result: :spoofed}
      )

    on_exit(fn -> if Process.alive?(client), do: Tcp.Client.stop(client) end)

    assert :ok = Tcp.Client.connect(client)

    assert_receive {:telemetry, [:modbuv, :connection, :connect, :stop], _,
                    %{channel_id: "ch1", config_revision: 3, result: :ok}},
                   1_000

    assert :ok =
             Tcp.Client.request(client, {1, {3, :r, :reg}, 0, 1},
               telemetry_context: %{device_id: "dev1", result: :spoofed_req}
             )

    assert {:ok, [42]} = Tcp.Client.confirmation(client)

    assert_receive {:telemetry, [:modbuv, :request, :stop], _,
                    %{
                      channel_id: "ch1",
                      config_revision: 3,
                      device_id: "dev1",
                      result: :ok
                    }},
                   1_000

    assert_receive {:telemetry, [:modbuv, :server, :request, :stop], _,
                    %{channel_id: "srv1", config_revision: 7, result: :ok}},
                   1_000
  end

  test "RTU master and slave propagate telemetry_context without overwriting native result" do
    bus_name = "virtual_ctx_#{System.unique_integer([:positive])}"
    {:ok, bus} = Rtu.VirtualBus.start_link()
    on_exit(fn -> if Process.alive?(bus), do: GenServer.stop(bus) end)

    {:ok, slave} =
      Rtu.Slave.start_link(
        tty: bus_name,
        model: %{1 => %{{:hr, 0} => 99}},
        transport: Rtu.Transport.Virtual,
        uart_opts: [bus: bus],
        telemetry_context: %{channel_id: "rtu_s", config_revision: 2, result: :spoofed}
      )

    on_exit(fn -> if Process.alive?(slave), do: Rtu.Slave.stop(slave) end)

    assert_receive {:telemetry, [:modbuv, :serial, :open, :stop], _,
                    %{role: :slave, channel_id: "rtu_s", config_revision: 2, result: :ok}},
                   1_000

    {:ok, master} =
      Rtu.Master.start_link(
        tty: bus_name,
        transport: Rtu.Transport.Virtual,
        uart_opts: [bus: bus],
        telemetry_context: %{channel_id: "rtu_m", config_revision: 5, result: :spoofed}
      )

    on_exit(fn -> if Process.alive?(master), do: Rtu.Master.stop(master) end)

    assert_receive {:telemetry, [:modbuv, :serial, :open, :stop], _,
                    %{role: :master, channel_id: "rtu_m", config_revision: 5, result: :ok}},
                   1_000

    Modbuv.Telemetry.set_raw_frame_owner(self())
    on_exit(fn -> Modbuv.Telemetry.set_raw_frame_owner(nil) end)

    assert {:ok, [99]} =
             Rtu.Master.request(master, {1, {3, :r, :reg}, 0, 1},
               telemetry_context: %{point_id: "p1", result: :spoofed_req}
             )

    for direction <- [:tx, :rx] do
      assert_receive {:telemetry, [:modbuv, :raw_frame], %{byte_size: size},
                      %{
                        channel_id: "rtu_m",
                        direction: ^direction,
                        transport: :virtual,
                        bytes: bytes
                      }}

      assert size == byte_size(bytes)
    end

    assert_receive {:telemetry, [:modbuv, :request, :stop], _,
                    %{
                      channel_id: "rtu_m",
                      config_revision: 5,
                      point_id: "p1",
                      result: :ok
                    }},
                   1_000
  end
end
