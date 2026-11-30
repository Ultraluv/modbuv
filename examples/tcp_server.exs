# Example: Modbus TCP server
# Usage: mix run examples/tcp_server.exs [port]

alias Modbuv.IEEE754
alias Modbuv.Tcp.Server

port = System.argv() |> List.first("1502") |> String.to_integer()
[temp_hi, temp_lo] = IEEE754.to_2_regs(23.5, :be)

model = %{
  1 => %{
    {:c, 0} => 1,
    {:c, 1} => 0,
    {:i, 0} => 1,
    {:hr, 0} => 100,
    {:hr, 1} => 200,
    {:hr, 2} => temp_hi,
    {:hr, 3} => temp_lo,
    {:ir, 0} => 42
  }
}

{:ok, server} = Server.start_link(port: port, model: model)
actual_port = :sys.get_state(server).port
IO.puts("Modbuv TCP server listening on 127.0.0.1:#{actual_port} (unit 1)")
IO.puts("Press Ctrl+C twice to stop.")
Process.sleep(:infinity)
