defmodule Modbuv.TcpClientTest do
  use ExUnit.Case, async: false
  alias Modbuv.Tcp
  alias Modbuv.Tcp.{Client, Server}

  @model %{1 => %{{:hr, 0} => 10, {:hr, 1} => 11}}

  defp server do
    {:ok, pid} = Server.start_link(port: 0, model: @model)
    {pid, :sys.get_state(pid).port}
  end

  defp client(port, extra \\ []) do
    params =
      Keyword.merge(
        [ip: {127, 0, 0, 1}, tcp_port: port, timeout: 1_000, active: false],
        extra
      )

    {:ok, pid} = Client.start_link(params)
    :ok = Client.connect(pid)
    pid
  end

  test "passive read, write, and exception" do
    {_s, port} = server()
    c = client(port)
    assert :ok = Client.request(c, {1, {3, :r, :reg}, 0, 2})
    assert {:ok, [10, 11]} = Client.confirmation(c)
    assert :ok = Client.request(c, {1, {6, :w, :reg}, 0, 99})
    assert :ok = Client.confirmation(c)
    assert :ok = Client.request(c, {1, {3, :r, :reg}, 9, 1})
    assert {:error, :eaddr} = Client.confirmation(c)
  end

  test "active read notification" do
    {_s, port} = server()
    c = client(port, active: true, d_pid: self())
    assert :ok = Client.request(c, {1, {3, :r, :reg}, 0, 1})
    assert_receive {:modbuv_tcp, {1, {3, :r, :reg}, 0, 1}, [10]}, 1_000
    assert :error = Client.confirmation(c)
  end

  test "closed client returns closed" do
    {_s, port} = server()
    c = client(port)
    assert :ok = Client.close(c)
    assert {:error, :closed} = Client.request(c, {1, {3, :r, :reg}, 0, 1})
  end

  test "configure and flush contracts" do
    {_s, port} = server()
    c = client(port)
    assert :error = Client.configure(c, ip: {127, 0, 0, 1})
    assert {:ok, %{}} = Client.flush(c)
    assert :ok = Client.close(c)
    assert :ok = Client.configure(c, ip: {127, 0, 0, 1}, tcp_port: port)
  end

  test "active client reassembles a response split across packets" do
    {:ok, listen} = :gen_tcp.listen(0, [:binary, packet: :raw, active: false, reuseaddr: true])
    {:ok, port} = :inet.port(listen)

    {:ok, c} =
      Client.start_link(
        ip: {127, 0, 0, 1},
        tcp_port: port,
        timeout: 1_000,
        active: true,
        d_pid: self()
      )

    :ok = Client.connect(c)
    assert :ok = Client.request(c, {1, {3, :r, :reg}, 0, 2})
    {:ok, sock} = :gen_tcp.accept(listen)
    {:ok, _req} = :gen_tcp.recv(sock, 0, 1_000)
    adu = Tcp.pack_res({1, {3, :r, :reg}, 0, 2}, [10, 11], 0)
    <<a::binary-size(4), b::binary>> = adu
    :ok = :gen_tcp.send(sock, a)
    Process.sleep(20)
    :ok = :gen_tcp.send(sock, b)
    assert_receive {:modbuv_tcp, {1, {3, :r, :reg}, 0, 2}, [10, 11]}, 1_000
    :gen_tcp.close(sock)
    :gen_tcp.close(listen)
  end

  test "passive timeout keeps the socket open and drains stale response on subsequent request" do
    {:ok, listen} = :gen_tcp.listen(0, [:binary, packet: :raw, active: false, reuseaddr: true])
    {:ok, port} = :inet.port(listen)

    {:ok, c} = Client.start_link(ip: {127, 0, 0, 1}, tcp_port: port, timeout: 100)
    :ok = Client.connect(c)
    {:ok, sock} = :gen_tcp.accept(listen)

    # 1. First request times out (slave does not reply in time)
    assert :ok = Client.request(c, {1, {3, :r, :reg}, 0, 1})
    assert {:error, :timeout} = Client.confirmation(c)

    # 2. Connection remains open and connected
    assert %{status: :connected} = Client.state(c)

    # 3. Subsequent request for another unit succeeds on the same connection
    assert :ok = Client.request(c, {2, {3, :r, :reg}, 5, 1})

    # 4. Server sends stale response for req 1 (transid 0), then response for req 2 (transid 1)
    :ok = :gen_tcp.send(sock, Tcp.pack_res({1, {3, :r, :reg}, 0, 1}, [111], 0))
    :ok = :gen_tcp.send(sock, Tcp.pack_res({2, {3, :r, :reg}, 5, 1}, [222], 1))

    # 5. Client drains the stale response and returns response for request 2
    assert {:ok, [222]} = Client.confirmation(c)

    :gen_tcp.close(sock)
    :gen_tcp.close(listen)
    Client.stop(c)
  end

  test "passive confirmation closes the client on real TCP disconnect" do
    {:ok, listen} = :gen_tcp.listen(0, [:binary, packet: :raw, active: false, reuseaddr: true])
    {:ok, port} = :inet.port(listen)

    {:ok, c} = Client.start_link(ip: {127, 0, 0, 1}, tcp_port: port, timeout: 500)
    :ok = Client.connect(c)
    {:ok, sock} = :gen_tcp.accept(listen)

    assert :ok = Client.request(c, {1, {3, :r, :reg}, 0, 1})
    :gen_tcp.close(sock)

    assert {:error, :closed} = Client.confirmation(c)
    assert %{status: :closed} = Client.state(c)

    :gen_tcp.close(listen)
    Client.stop(c)
  end

  test "calling connect/1 when already connected is idempotent and does not leak socket" do
    {s, port} = server()
    c = client(port)
    first_socket = Client.state(c).socket

    assert :ok = Client.connect(c)
    assert Client.state(c).socket == first_socket

    Client.stop(c)
    Server.stop(s)
  end

  test "passive client rejects second request with :busy while one is in flight" do
    {s, port} = server()
    c = client(port)

    assert :ok = Client.request(c, {1, {3, :r, :reg}, 0, 1})
    assert {:error, :busy} = Client.request(c, {1, {3, :r, :reg}, 0, 1})
    assert {:ok, [10]} = Client.confirmation(c)

    Client.stop(c)
    Server.stop(s)
  end

  test "active client times out unanswered request and cleans up pending state" do
    {:ok, listen} = :gen_tcp.listen(0, [:binary, packet: :raw, active: false, reuseaddr: true])
    {:ok, port} = :inet.port(listen)

    c = client(port, active: true, d_pid: self(), timeout: 60)
    {:ok, sock} = :gen_tcp.accept(listen)

    req = {1, {3, :r, :reg}, 0, 1}
    assert :ok = Client.request(c, req)
    assert_receive {:modbuv_tcp, ^req, {:error, :timeout}}, 500
    assert Client.state(c).pending_msg == %{}
    assert Client.state(c).pending_started == %{}

    :gen_tcp.close(sock)
    :gen_tcp.close(listen)
    Client.stop(c)
  end

  test "active client skips occupied transid, validates response unit/fc before popping, and notifies d_pid on disconnect" do
    {:ok, listen} = :gen_tcp.listen(0, [:binary, packet: :raw, active: false, reuseaddr: true])
    {:ok, port} = :inet.port(listen)

    c = client(port, active: true, d_pid: self(), timeout: 2_000, max_inflight: 2)
    {:ok, sock} = :gen_tcp.accept(listen)

    req1 = {1, {3, :r, :reg}, 0, 1}
    req2 = {1, {3, :r, :reg}, 1, 1}
    req3 = {1, {3, :r, :reg}, 2, 1}

    assert :ok = Client.request(c, req1)
    assert :ok = Client.request(c, req2)
    # Enforces max_inflight: 2
    assert {:error, :busy} = Client.request(c, req3)

    # Wrong unit/FC response for transid 0 must NOT remove req1
    wrong_unit_adu = Tcp.pack_res({2, {3, :r, :reg}, 0, 1}, [999], 0)
    :ok = :gen_tcp.send(sock, wrong_unit_adu)
    refute_receive {:modbuv_tcp, ^req1, _}, 50
    assert Map.has_key?(Client.state(c).pending_msg, 0)

    # Valid out-of-order response for transid 1 succeeds
    :ok = :gen_tcp.send(sock, Tcp.pack_res(req2, [22], 1))
    assert_receive {:modbuv_tcp, ^req2, [22]}, 500

    # Force transid wrap back to 0 (which is still occupied by req1) -> must skip to 1!
    :sys.replace_state(c, fn s -> %{s | transid: 0} end)
    assert :ok = Client.request(c, req3)
    assert Map.keys(Client.state(c).pending_msg) |> Enum.sort() == [0, 1]

    # Disconnect notifies d_pid for BOTH remaining inflight requests
    :gen_tcp.close(sock)
    assert_receive {:modbuv_tcp, ^req1, {:error, :closed}}, 500
    assert_receive {:modbuv_tcp, ^req3, {:error, :closed}}, 500

    :gen_tcp.close(listen)
    Client.stop(c)
  end

  test "passive client rejects MBAP length > 254 without reading oversized body" do
    {:ok, listen} = :gen_tcp.listen(0, [:binary, packet: :raw, active: false, reuseaddr: true])
    {:ok, port} = :inet.port(listen)

    c = client(port, timeout: 500)
    {:ok, sock} = :gen_tcp.accept(listen)

    assert :ok = Client.request(c, {1, {3, :r, :reg}, 0, 1})
    # Send 6-byte header claiming length = 500 (> 254) with no body bytes
    :ok = :gen_tcp.send(sock, <<0::16, 0::16, 500::16>>)
    assert {:error, :ebadresp} = Client.confirmation(c)
    assert %{status: :closed} = Client.state(c)

    :gen_tcp.close(sock)
    :gen_tcp.close(listen)
    Client.stop(c)
  end
end
