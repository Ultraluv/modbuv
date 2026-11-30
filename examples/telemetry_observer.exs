# Example: Observing Modbus TCP & RTU requests with :telemetry
# Usage: mix run examples/telemetry_observer.exs

defmodule Modbuv.Examples.TelemetryLogger do
  def handle_event([:modbuv, :request, :stop], %{duration: duration}, meta, _config) do
    rtt_ms = System.convert_time_unit(duration, :native, :microsecond) / 1000

    IO.puts(
      "[Telemetry] #{meta.transport}/#{meta.role} (#{meta.mode}) " <>
        "slave=#{meta.slave} fc=#{meta.fc} result=#{meta.result} " <>
        "reason=#{inspect(meta.reason)} rtt=#{:erlang.float_to_binary(rtt_ms, decimals: 3)}ms"
    )
  end

  def handle_event([:modbuv, :request, :start], _measurements, _meta, _config), do: :ok
end

alias Modbuv.Rtu.{Master, Slave}
alias Modbuv.Tcp.{Client, Server}

handler_id = "modbuv-example-telemetry"

:ok =
  :telemetry.attach_many(
    handler_id,
    [[:modbuv, :request, :start], [:modbuv, :request, :stop]],
    &Modbuv.Examples.TelemetryLogger.handle_event/4,
    nil
  )

model = %{1 => %{{:hr, 0} => 123, {:hr, 1} => 456}}

# TCP round-trip
{:ok, server} = Server.start_link(port: 0, model: model)
port = :sys.get_state(server).port
{:ok, client} = Client.start_link(ip: {127, 0, 0, 1}, tcp_port: port, timeout: 1_000)
:ok = Client.connect(client)

:ok = Client.request(client, {1, {3, :r, :reg}, 0, 2})
{:ok, _} = Client.confirmation(client)

:ok = Client.request(client, {1, {3, :r, :reg}, 99, 1})
{:error, :eaddr} = Client.confirmation(client)

Client.stop(client)
Server.stop(server)

# RTU virtual bus round-trip
tty = "virtual:telemetry_demo_#{System.unique_integer([:positive])}"
{:ok, slave} = Slave.start_link(tty: tty, model: model)
{:ok, master} = Master.start_link(tty: tty, timeout: 1_000)

{:ok, _} = Master.request(master, {1, {3, :r, :reg}, 0, 2})
:ok = Master.request(master, {0, {6, :w, :reg}, 0, 999})

Master.stop(master)
Slave.stop(slave)
:telemetry.detach(handler_id)
