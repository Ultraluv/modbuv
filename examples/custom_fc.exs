# Example: Custom vendor function codes + runtime set_fc_map + exception notifications
# Usage: mix run examples/custom_fc.exs

alias Modbuv.Tcp.{Client, Server}

model = %{
  1 => %{
    {:hr, 0} => 1000,
    {:hr, 1} => 2000
  }
}

# Start TCP server with active: true to receive :server_request / :server_exception notifications
{:ok, server} = Server.start_link(port: 0, model: model, active: true)
port = :sys.get_state(server).port

{:ok, client} = Client.start_link(ip: {127, 0, 0, 1}, tcp_port: port, timeout: 1_000)
:ok = Client.connect(client)

# 1. Before registration, vendor FC 65 returns :efun and emits :server_exception
:ok = Client.request(client, {1, {65, :r, :reg}, 0, 2})
{:error, :efun} = Client.confirmation(client)
IO.puts("Before set_fc_map -> FC 65 returned {:error, :efun}")

receive do
  {:modbuv_tcp, {:server_exception, _adu, unit, fc, reason, _tid}} ->
    IO.puts("Server notified exception: unit=#{unit}, fc=#{fc}, reason=#{reason}")
after
  500 -> :ok
end

# 2. Hot-register custom vendor function codes (FC 65 read, FC 66 write) on the live server
:ok =
  Server.set_fc_map(server, %{
    65 => {:r, :reg, :hr},
    66 => {:w, :reg, :hr, :single}
  })

# 3. Same open TCP connection immediately supports FC 65 and FC 66
:ok = Client.request(client, {1, {65, :r, :reg}, 0, 2})
{:ok, vals} = Client.confirmation(client)
IO.puts("After set_fc_map -> FC 65 read: #{inspect(vals)}")

:ok = Client.request(client, {1, {66, :w, :reg}, 0, 5555})
:ok = Client.confirmation(client)

:ok = Client.request(client, {1, {65, :r, :reg}, 0, 2})
{:ok, updated} = Client.confirmation(client)
IO.puts("After FC 66 write -> FC 65 read: #{inspect(updated)}")

Client.stop(client)
Server.stop(server)
