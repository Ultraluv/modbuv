# Example: Hardware-free Modbus RTU Master + multi-slave over in-memory VirtualBus
# Usage: mix run examples/rtu_virtual_bus.exs

alias Modbuv.Rtu.{Master, Slave}

tty = "virtual:example_bus_#{System.unique_integer([:positive])}"

model = %{
  1 => %{{:hr, 0} => 10, {:hr, 1} => 20, {:c, 0} => 1},
  2 => %{{:hr, 0} => 300, {:hr, 1} => 400}
}

{:ok, slave} = Slave.start_link(tty: tty, model: model)
{:ok, master} = Master.start_link(tty: tty, timeout: 1_000)

{:ok, u1_vals} = Master.request(master, {1, {3, :r, :reg}, 0, 2})
IO.puts("Unit 1 HR 0..1: #{inspect(u1_vals)}")

:ok = Master.request(master, {1, {6, :w, :reg}, 1, 99})
{:ok, u1_after} = Master.request(master, {1, {3, :r, :reg}, 0, 2})
IO.puts("Unit 1 HR 0..1 after FC 6 write: #{inspect(u1_after, charlists: :as_lists)}")

{:ok, u2_vals} = Master.request(master, {2, {3, :r, :reg}, 0, 2})
IO.puts("Unit 2 HR 0..1: #{inspect(u2_vals)}")

# Broadcast write (slave 0): returns :ok immediately without waiting for timeout
:ok = Master.request(master, {0, {6, :w, :reg}, 0, 777})
IO.puts("Broadcast write (slave 0) sent successfully")

# Exception handling (out-of-range register address)
{:error, reason} = Master.request(master, {1, {3, :r, :reg}, 999, 1})
IO.puts("Expected exception on invalid address: #{inspect(reason)}")

Master.stop(master)
Slave.stop(slave)
