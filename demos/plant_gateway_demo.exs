# End-to-end industrial plant gateway demonstration.
# Combines Modbus TCP PLC server/client (IEEE754 floats + coils),
# Modbus RTU multi-drop VirtualBus field sensors (unicast + broadcast),
# custom vendor function codes, and live :telemetry RTT observability.
# Run with: mix run demos/plant_gateway_demo.exs

defmodule Modbuv.Demos.PlantTelemetry do
  def handle_event([:modbuv, :request, :stop], %{duration: duration}, meta, _config) do
    rtt_ms = System.convert_time_unit(duration, :native, :microsecond) / 1000

    IO.puts(
      "  [telemetry] #{meta.transport}:#{meta.role} slave=#{meta.slave} fc=#{meta.fc} " <>
        "-> #{meta.result} (#{:erlang.float_to_binary(rtt_ms, decimals: 3)} ms)"
    )
  end
end

alias Modbuv.IEEE754
alias Modbuv.Rtu.{Master, Slave}
alias Modbuv.Tcp.{Client, Server}

:ok =
  :telemetry.attach(
    "plant-gateway-demo",
    [:modbuv, :request, :stop],
    &Modbuv.Demos.PlantTelemetry.handle_event/4,
    nil
  )

IO.puts("=== 1. Starting Modbus TCP PLC Server ===")
[sp_hi, sp_lo] = IEEE754.to_2_regs(65.25, :be)

plc_model = %{
  1 => %{
    {:c, 0} => 0,
    {:hr, 0} => sp_hi,
    {:hr, 1} => sp_lo,
    {:ir, 0} => 1200
  }
}

{:ok, plc_server} = Server.start_link(port: 0, model: plc_model)
plc_port = :sys.get_state(plc_server).port

{:ok, hmi_client} = Client.start_link(ip: {127, 0, 0, 1}, tcp_port: plc_port, timeout: 1_000)
:ok = Client.connect(hmi_client)

:ok = Client.request(hmi_client, {1, {3, :r, :reg}, 0, 2})
{:ok, sp_regs} = Client.confirmation(hmi_client)
IO.puts("PLC initial temperature setpoint: #{IEEE754.from_2_regs(sp_regs, :be)} °C")

# Update setpoint to 72.5 °C and open valve coil 0
new_sp_regs = IEEE754.to_2_regs(72.5, :be)
:ok = Client.request(hmi_client, {1, {16, :w, :reg}, 0, new_sp_regs})
:ok = Client.confirmation(hmi_client)

:ok = Client.request(hmi_client, {1, {5, :w, :bit}, 0, 1})
:ok = Client.confirmation(hmi_client)

:ok = Client.request(hmi_client, {1, {3, :r, :reg}, 0, 2})
{:ok, updated_sp_regs} = Client.confirmation(hmi_client)
IO.puts("PLC updated temperature setpoint: #{IEEE754.from_2_regs(updated_sp_regs, :be)} °C")

IO.puts("\n=== 2. Polling RS-485 Field Sensors over VirtualBus ===")
bus_tty = "virtual:plant_rs485_#{System.unique_integer([:positive])}"

rs485_model = %{
  1 => %{{:hr, 0} => 245, {:hr, 1} => 600},
  2 => %{{:hr, 0} => 1013, {:hr, 1} => 520}
}

{:ok, field_slaves} = Slave.start_link(tty: bus_tty, model: rs485_model)
{:ok, rtu_master} = Master.start_link(tty: bus_tty, timeout: 1_000)

{:ok, sensor1} = Master.request(rtu_master, {1, {3, :r, :reg}, 0, 2})
{:ok, sensor2} = Master.request(rtu_master, {2, {3, :r, :reg}, 0, 2})
IO.puts("RS-485 Sensor #1 registers: #{inspect(sensor1)}")
IO.puts("RS-485 Sensor #2 registers: #{inspect(sensor2)}")

# Broadcast time-sync / reset command to all RS-485 slaves (slave 0)
:ok = Master.request(rtu_master, {0, {6, :w, :reg}, 0, 0})
IO.puts("RS-485 broadcast command dispatched cleanly.")

# Clean teardown
Master.stop(rtu_master)
Slave.stop(field_slaves)
Client.stop(hmi_client)
Server.stop(plc_server)
:telemetry.detach("plant-gateway-demo")

IO.puts("\nPlant gateway demo completed cleanly.")
