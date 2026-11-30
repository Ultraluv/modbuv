# Example: Modbus TCP client (passive read/write + IEEE754 float + active mode)
# Usage:
#   mix run examples/tcp_client.exs [port]
# If no port is given, starts an embedded TCP server on an ephemeral port so it runs standalone.

alias Modbuv.IEEE754
alias Modbuv.Tcp.{Client, Server}

{server, port} =
  case System.argv() do
    [port_str | _] ->
      {nil, String.to_integer(port_str)}

    [] ->
      [hi, lo] = IEEE754.to_2_regs(23.5, :be)

      model = %{
        1 => %{
          {:c, 0} => 1,
          {:hr, 0} => 100,
          {:hr, 1} => 200,
          {:hr, 2} => hi,
          {:hr, 3} => lo
        }
      }

      {:ok, s} = Server.start_link(port: 0, model: model)
      {s, :sys.get_state(s).port}
  end

# 1. Passive client: request/2 + confirmation/1
{:ok, client} = Client.start_link(ip: {127, 0, 0, 1}, tcp_port: port, timeout: 1_000)
:ok = Client.connect(client)

:ok = Client.request(client, {1, {3, :r, :reg}, 0, 2})
{:ok, regs} = Client.confirmation(client)
IO.puts("[Passive] Read HR 0..1: #{inspect(regs)}")

:ok = Client.request(client, {1, {3, :r, :reg}, 2, 2})
{:ok, float_regs} = Client.confirmation(client)
IO.puts("[Passive] Read IEEE754 float (HR 2..3): #{IEEE754.from_2_regs(float_regs, :be)}")

:ok = Client.request(client, {1, {6, :w, :reg}, 0, 321})
:ok = Client.confirmation(client)
IO.puts("[Passive] Wrote HR 0 = 321")

Client.stop(client)

# 2. Active client: responses delivered asynchronously to d_pid
{:ok, active_client} =
  Client.start_link(
    ip: {127, 0, 0, 1},
    tcp_port: port,
    timeout: 1_000,
    active: true,
    d_pid: self()
  )

:ok = Client.connect(active_client)
:ok = Client.request(active_client, {1, {3, :r, :reg}, 0, 1})

receive do
  {:modbuv_tcp, frame, values} ->
    IO.puts("[Active] Received #{inspect(frame)} -> #{inspect(values)}")
after
  1_000 ->
    IO.puts("[Active] Timed out waiting for response")
end

Client.stop(active_client)
if server, do: Server.stop(server)
