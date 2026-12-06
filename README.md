# modbuv

[![Hex.pm](https://img.shields.io/hexpm/v/modbuv.svg)](https://hex.pm/packages/modbuv)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

`modbuv` is a high-performance, robust Elixir/OTP Modbus library driven by **numeric function codes** (`1..127`). It provides complete support for **Modbus TCP (Client & Server)** and **Modbus RTU (Master & Slave)**.

Unlike legacy libraries that bind commands to fixed atomic symbols (e.g., `:rhr`, `:rc`), `modbuv` handles any standard or vendor-specific function code without modifying the library or configuring translations.

---

## Features

- **Numeric Function-Code Driven**: Function codes (`1..127`) are passed directly into the API without hardcoded symbol tables.
- **Vendor-Specific Function Codes**: Seamlessly supports proprietary function codes through configurable `FcMap` registries.
- **Robust Framing & Deframing**:
  - **TCP**: Full MBAP header stream framing, handling split packets and coalesced messages.
  - **RTU**: Sliding-window byte-by-byte resynchronization and dynamic frame length deduction via `Circuits.UART.Framing`.
- **Concurrency & Serialization**: RTU Master request serialization with `:busy` protection.
- **Dual Operating Modes**: Both `active` (asynchronous event streaming) and `passive` (synchronous call/confirmation) modes for all roles.
- **Atomic Multi-Writes**: All-or-nothing in-memory register/coil transactions.
- **Pure Function Decoupling**: Pure PDU encoding/decoding and DB state transitions separate from OTP transport processes.
- **Standard Helpers**: IEEE754 32-bit float conversions (big-endian and little-endian word orders) and fast table-driven CRC16.
- **Telemetry & Diagnostics**: Structured `:telemetry` events for TCP connect/close, RTU serial open (with normalized reasons), unified request start/stop stages & results (`:ok`, `:timeout`, `:exception`, `:closed`, `:error`), correlation IDs, and RTU CRC/drop counters.

---

## Installation

Add `modbuv` to your list of dependencies in `mix.exs`:

```elixir
def deps do
  [
    {:modbuv, "~> 0.1.16"}
  ]
end
```

---

## Core Frame Model

Every request frame is represented as a 4-element tuple:

```elixir
{slave, {fc, direction, width}, address, argument}
```

| Field | Type | Description |
|---|---|---|
| `slave` | `1..247` (RTU) / `0..255` (TCP) | RTU unicast address (`0` allowed for write broadcast) or TCP Unit ID |
| `fc` | `1..127` | Numeric Modbus function code |
| `direction` | `:r \| :w` | `:r` for read, `:w` for write |
| `width` | `:bit \| :reg` | `:bit` for coils/discrete inputs, `:reg` for 16-bit registers |
| `address` | `0..65535` | 0-based starting address |
| `argument` | integer / list | Read: count (positive integer). Single-write: value (integer). Multi-write: values (non-empty list). |

### Examples

```elixir
# Standard reads
{1, {1, :r, :bit}, 0, 10}             # Read 10 coils starting from address 0
{1, {3, :r, :reg}, 100, 2}            # Read 2 holding registers starting from address 100

# Standard writes
{1, {5, :w, :bit}, 0, 1}              # Write single coil 0 to ON (1)
{1, {6, :w, :reg}, 100, 1234}         # Write single holding register 100
{1, {15, :w, :bit}, 0, [1, 0, 1]}     # Write multiple coils
{1, {16, :w, :reg}, 100, [10, 20]}    # Write multiple holding registers

# Vendor-specific function codes
{1, {0x64, :r, :reg}, 0, 4}           # Vendor function code 0x64 (read 4 registers)
{1, {0x6E, :w, :reg}, 0, [5, 6]}      # Vendor function code 0x6E (multi-register write)
```

---

## Usage Guide

### 1. Modbus TCP Client

#### Passive Mode (Synchronous)

```elixir
alias Modbuv.Tcp.Client

# Start and connect
{:ok, c} = Client.start_link(ip: {192, 168, 1, 10}, tcp_port: 502, timeout: 2_000)
:ok = Client.connect(c)

# Read holding registers
:ok = Client.request(c, {1, {3, :r, :reg}, 0, 2})
{:ok, [10, 20]} = Client.confirmation(c)

# Write holding registers
:ok = Client.request(c, {1, {16, :w, :reg}, 0, [30, 40]})
:ok = Client.confirmation(c)

# Clean up
Client.close(c)
Client.stop(c)
```

#### Active Mode (Asynchronous Notifications)

```elixir
# Responses are delivered directly to d_pid (defaults to calling process)
{:ok, c} = Client.start_link(ip: {127, 0, 0, 1}, tcp_port: 502, active: true, d_pid: self())
:ok = Client.connect(c)

:ok = Client.request(c, {1, {3, :r, :reg}, 0, 2})

receive do
  {:modbuv_tcp, {1, {3, :r, :reg}, 0, 2}, [10, 20]} ->
    IO.puts("Received registers asynchronously!")
  {:modbuv_tcp, frame, {:error, reason}} ->
    IO.puts("Request failed: #{inspect(reason)}")
end
```

---

### 2. Modbus TCP Server

```elixir
alias Modbuv.Tcp.Server

# Define initial data model
# Format: %{slave_id => %{{region, address} => value}}
# Regions: :c (coil), :i (discrete input), :hr (holding register), :ir (input register)
model = %{
  1 => %{
    {:c, 0} => 1,
    {:hr, 0} => 10,
    {:hr, 1} => 20
  }
}

# Start server listening on port 502 (or 0 for ephemeral port)
{:ok, server} = Server.start_link(port: 502, model: model)

# Or bind to a specific local IP with a strict read-only FC03/FC04 whitelist,
# live snapshot read callback, and optional 0x0B response for unknown units
{:ok, ro_server} =
  Server.start_link(
    port: 1502,
    bind_ip: {127, 0, 0, 2},
    model: %{1 => %{{:hr, 0} => 10, {:hr, 1} => 20, {:ir, 0} => 200}},
    fc_map_mode: :replace,
    fc_map: %{3 => {:r, :reg, :hr}, 4 => {:r, :reg, :ir}},
    unknown_unit: :gateway_target_failed_to_respond,
    read_registers: fn %{unit_id: 1, region: _region, address: _addr, quantity: qty} ->
      {:ok, List.duplicate(0, qty)}
    end
  )

# Atomically refresh local :hr or :ir registers independent of fc_map
:ok = Server.put_registers(ro_server, 1, :hr, 0, [111, 222])
:ok = Server.put_registers(ro_server, 1, :ir, 0, [333])

# Query connected TCP peers (or register `connection_callback: fn event, peer -> ... end`
# at startup to receive `:connected` / `:disconnected` notifications with `%{ip: ip, port: port}`)
active_count = Server.client_count(server)
peers = Server.clients(server)

# Directly update or query server DB via frame tuples (enforces fc_map)
Server.update(server, {1, {6, :w, :reg}, 0, 99})
[99] = Server.update(server, {1, {3, :r, :reg}, 0, 1})
db = Server.get_db(server)

# Stop server cleanly
Server.stop(ro_server)
Server.stop(server)
```

---

### 3. Modbus RTU Master

```elixir
alias Modbuv.Rtu.Master

# Start master on serial port
{:ok, master} =
  Master.start_link(
    tty: "/dev/ttyUSB0",
    timeout: 1_000,
    uart_opts: [speed: 9600, data_bits: 8, stop_bits: 1, parity: :none]
  )

# Send request (Master automatically derives response length and verifies CRC)
{:ok, [10, 20]} = Master.request(master, {1, {3, :r, :reg}, 0, 2})
:ok = Master.request(master, {1, {6, :w, :reg}, 0, 99})

# Stop master
Master.stop(master)
```

---

### 4. Modbus RTU Slave

```elixir
alias Modbuv.Rtu.Slave

model = %{
  1 => %{
    {:hr, 0} => 10,
    {:hr, 1} => 20
  }
}

{:ok, slave} =
  Slave.start_link(
    tty: "/dev/ttyUSB1",
    model: model,
    timeout: 1_000,
    uart_opts: [speed: 9600, data_bits: 8, stop_bits: 1, parity: :none]
  )

# Query local DB
current_db = Slave.get_db(slave)

# Stop slave
Slave.stop(slave)
```

---

### Per-unit function-code maps

TCP servers and RTU slaves accept the startup option `:unit_fc_maps`.
Each entry is a complete function-code map for one unit. Units absent from
`:unit_fc_maps` use the server-level `:fc_map`. An empty map disables all
function codes for that unit. Include each served unit in `:model`.

```elixir
model: %{
  1 => %{{:hr, 0} => 10, {:hr, 1} => 20},
  2 => %{{:hr, 0} => 0, {:hr, 1} => 0}
},
unit_fc_maps: %{
  1 => %{65 => {:r, :reg, :hr}},
  2 => %{65 => {:w, :reg, :hr, :multi}}
}
```

Here FC65 reads holding registers on unit 1 and writes multiple holding
registers on unit 2. TCP selects the map before decoding the request.
RTU selects it for framing and decoding. For an RTU function code disabled
on a unit, the server-level map can supply the frame layout so the slave
can decode the frame boundary and return exception 01.

`set_fc_map/3` updates the server-level map. RTU broadcast writes use that
map for unit 0 and reach only units whose effective entry exactly matches
the broadcast entry. The broadcast stays silent on the bus.

### Synchronous read and write callbacks

Both `Tcp.Server.start_link/1` and `Rtu.Slave.start_link/1` accept
`:read_callback` and `:write_callback`. Each is an arity-one function. The
server or slave waits for its result before responding to the Modbus request.

The request map includes `:unit_id`, `:function_code`, `:region`, `:width`,
`:address`, and `:quantity`. The region comes from `fc_map`.

| Region | Max read | Max multi-write | Default reads | Default writes |
| --- | ---: | ---: | --- | --- |
| `:c` (coils) | 2,000 | 1,968 | FC01 | FC05, FC15 |
| `:i` (discrete inputs) | 2,000 | 1,968 | FC02 | Requires a custom function code |
| `:hr` (holding registers) | 125 | 123 | FC03 | FC06, FC16 |
| `:ir` (input registers) | 125 | 123 | FC04 | Requires a custom function code |

The mapped region determines the read limit for TCP and RTU, and multi-writes
enforce Modbus V1.1b3 limits (`1..1,968` bits, `1..123` registers) on both client
packing and server/slave request handling. A mapping with register-width responses
also has a 125-value read limit to fit the PDU.

Both callbacks support custom function codes. For example, this server
stores two input registers in an Agent and exposes them through FC04,
custom read FC67, and custom multi-write FC66.

```elixir
{:ok, registers} = Agent.start_link(fn -> [10, 20] end)

{:ok, server} =
  Modbuv.Tcp.Server.start_link(
    port: 1502,
    model: %{1 => %{}},
    fc_map: %{66 => {:w, :reg, :ir, :multi}, 67 => {:r, :reg, :ir}},
    read_callback: fn
      %{region: :ir, address: 0, quantity: 2} -> {:ok, Agent.get(registers, & &1)}
      %{region: :ir} -> {:error, :illegal_data_address}
      _request -> :default
    end,
    write_callback: fn
      %{region: :ir, address: 0, values: [_, _] = values} ->
        Agent.update(registers, fn _previous -> values end)

      %{region: :ir} ->
        {:error, :illegal_data_address}

      _request ->
        :default
    end
  )
```

Pass the same `model`, `fc_map`, and callback options to
`Rtu.Slave.start_link/1` along with its `tty`. For RTU custom writes, use
`:single` or `:multi` in the function-code entry to select the request
frame layout. For example, `65 => {:w, :bit, :i, :single}` enables writes
to discrete inputs.

- **Read** returns `{:ok, values}` with exactly `quantity` integers. Bit
  values are 0 or 1 and register values are 0 through 65535.
- **Write** also receives `:values`, a list for both single and multiple
  writes. Return `:ok` after applying the entire write in your backend.
- **Fallback** returns `:default` from either callback to use the local
  model for that request. A callback-handled operation uses the callback's
  backend alone. Include each served unit ID in `model`, using an empty
  unit map if all its addresses are handled by callbacks.
- **Errors** return `{:error, :illegal_function}`, `{:error, :illegal_data_address}`,
  `{:error, :illegal_data_value}`, or `{:error, :server_device_failure}`
  for Modbus exceptions 01, 02, 03, and 04. Raised exceptions and invalid
  callback results produce exception 04.

The existing `:read_registers` option is used when `:read_callback` is
omitted. Local DB APIs such as `Server.update/2`, `Slave.request/2`, and
`put_registers/5` access the local model directly. TCP callbacks can run
concurrently across connections. An RTU broadcast calls the write callback
once per eligible unit in 1 through 247 and sends no response.

---

### 5. In-Memory Virtual Bus & Pluggable Transports (Hardware-Free Testing)

`modbuv` provides an in-memory RS-485 virtual bus and a pluggable transport layer (`Modbuv.Rtu.Transport`). You can run full end-to-end Modbus RTU tests and LiveView simulations in pure memory **without any physical serial ports, USB dongles, or OS-level `socat` pseudo-terminals**:

```elixir
alias Modbuv.Rtu.{Master, Slave}

model = %{1 => %{{:hr, 0} => 10, {:hr, 1} => 20}}

# 1. Start virtual slave on the shared in-memory bus
{:ok, slave} = Slave.start_link(tty: "virtual", model: model)

# 2. Start virtual master on the same bus
{:ok, master} = Master.start_link(tty: "virtual")

# 3. Read and write directly in pure memory!
{:ok, [10, 20]} = Master.request(master, {1, {3, :r, :reg}, 0, 2})
:ok = Master.request(master, {1, {6, :w, :reg}, 0, 99})
{:ok, [99, 20]} = Master.request(master, {1, {3, :r, :reg}, 0, 2})

# 4. Clean up
Slave.stop(slave)
Master.stop(master)
```

> **Multi-Bus Isolation**: Use `tty: "virtual:my_bus"` or `tty: "virtual:test_1"` to run concurrent, isolated virtual buses in parallel without cross-talk during testing.
>
> **Custom Transports**: Implement `@behaviour Modbuv.Rtu.Transport` and inject via `transport: MyTransport`.

---

### 6. Vendor Custom Function Codes (`FcMap`)

For Server and Slave roles, function codes are mapped to memory regions using `Modbuv.FcMap`. You can register custom function codes during startup or update them dynamically at runtime:

```elixir
# Register:
# - FC 0x64 as a read of holding registers (:hr)
# - FC 0x6E as a multiple-write of holding registers (:hr, :multi)
custom_map = %{
  0x64 => {:r, :reg, :hr},
  0x6E => {:w, :reg, :hr, :multi}
}

# Provide to TCP Server or RTU Slave at startup
{:ok, server} = Modbuv.Tcp.Server.start_link(port: 502, model: model, fc_map: custom_map)
{:ok, slave}  = Modbuv.Rtu.Slave.start_link(tty: "/dev/ttyUSB1", model: model, fc_map: custom_map)

# Or update dynamically at runtime (propagates to all active TCP connections / updates RTU framer):
:ok = Modbuv.Tcp.Server.set_fc_map(server, %{0x65 => {:r, :reg, :hr}})
:ok = Modbuv.Rtu.Slave.set_fc_map(slave, %{0x65 => {:r, :reg, :hr}})
```

> **Note on Custom Write Codes (`:single` vs `:multi`)**:
> - **TCP**: Because MBAP headers specify exact PDU length, custom write codes parse both single-write (4-byte body) and multi-write (`5 + byte_count` body) transparently.
> - **RTU**: The RS485 serial framer requires explicit frame length determination. Custom write codes for RTU slaves must be explicitly registered as `:single` (fixed 8-byte ADU) or `:multi` (variable length derived from `byte_count`).

---

### 7. Helpers

#### IEEE754 Float Conversion

```elixir
alias Modbuv.IEEE754

# Big-endian (high register first)
IEEE754.from_2_regs(0x40A0, 0x0000, :be)    # => 5.0
IEEE754.to_2_regs(5.0, :be)                 # => [0x40A0, 0x0000]

# Little-endian (low register first)
IEEE754.from_2_regs(0x0000, 0x40A0, :le)    # => 5.0
IEEE754.to_2_regs(5.0, :le)                 # => [0x0000, 0x40A0]

# Multiple floats
IEEE754.from_2n_regs([0xC0A0, 0x0000, 0x40A0, 0x0000], :be) # => [-5.0, 5.0]
```

#### CRC16 Calculation

```elixir
Modbuv.CRC.crc(<<0x01, 0x03, 0x00, 0x00, 0x00, 0x01>>) # => 0x0A84
```

---

### 8. Telemetry

`Modbuv.Tcp.Client`, `Modbuv.Rtu.Master`, and `Modbuv.Rtu.Slave` emit structured
`:telemetry` events for connection/serial lifecycle and request execution:

- **Connection & Serial Lifecycle**
  - `[:modbuv, :connection, :connect, :stop]` — emitted on every TCP connect attempt (`duration`, `connection_id`, `host`, `port`, `result: :ok | :error`, `reason`).
  - `[:modbuv, :connection, :closed]` — emitted once when an established TCP connection closes (`connection_id`, `reason: :local_close | :peer_closed | {:tcp_error, r} | {:send_error, r} | :protocol_error`, `inflight_count`).
  - `[:modbuv, :serial, :open, :stop]` — emitted on every RTU serial open attempt (`role: :master | :slave`, `tty`, `result`, normalized `reason: :permission_denied | :not_found | :busy | ...`, `raw_reason`, `duration`).
- **Server & Model Lifecycle**
  - `[:modbuv, :server, :listen, :stop]` — emitted on every TCP server bind/listen attempt (`bind_ip`, `port`, `fc_map_mode`, `result: :ok | :error`, `reason`, `duration`).
  - `[:modbuv, :server, :request, :stop]` — emitted when a TCP server handler or RTU slave completes a request or returns a Modbus exception (`transport: :tcp | :rtu`, `role: :server | :slave`, `slave`, `fc`, `start_address`, `quantity`, `transaction_id` / `tty`, `result: :ok | :exception | :error`, `reason`, `exception_code`, `duration`).
  - `[:modbuv, :model, :put_registers, :stop]` — emitted on every `Server.put_registers/5` or `Slave.put_registers/5` call (`transport`, `role`, `unit`, `region`, `start_address`, `quantity`, `result`, `reason`, `duration`).
- **Request Lifecycle**
  - `[:modbuv, :request, :start]` — emitted immediately before a request enters the transport send attempt.
  - `[:modbuv, :request, :stop]` — emitted **exactly once** per request when it succeeds, times out, fails to send, receives a Modbus exception, or is aborted by disconnect.
  - Measurements: `%{duration: native, monotonic_time: native}` (monotonic duration from the start of the send attempt; RTU responses also include `crc_errors` and `dropped_bytes`).
  - Metadata: `transport`, `role`, `mode`, `slave`, `fc`, `start_address`, `quantity`, plus `connection_id` & `transaction_id` (TCP) or `tty` (RTU).
  - Stop metadata adds:
    - `stage`: `:send` or `:response`
    - `result`: `:ok`, `:timeout`, `:exception`, `:closed`, or `:error`
    - `reason`: `nil` on `:ok`, or the underlying error/exception atom
    - `exception_code`: Modbus exception code (`1..11`) when `result == :exception`, otherwise `nil`
- **Telemetry Context (`telemetry_context`)**: Pass an optional flat scalar `telemetry_context: %{...}` map to `Modbuv.Tcp.Client.start_link/2`, `Modbuv.Tcp.Server.start_link/2`, `Modbuv.Rtu.Master.start_link/2`, `Modbuv.Rtu.Slave.start_link/2`, or per-request via `Client.request/3` / `Master.request/3`. Caller context is merged underneath native library metadata so keys such as `:result`, `:stage`, and `:reason` are never overwritten.
- **Opt-In Raw Frame Capture (`[:modbuv, :raw_frame]`)**: Disabled by default (`false`, zero steady-state overhead). Enable at runtime with `Modbuv.Telemetry.set_raw_frame(true)` or bind capture lifetime to a local sniffer process via `Modbuv.Telemetry.set_raw_frame_owner(pid)` (automatically disables if `pid` exits). Emits `%{byte_size: n}` and `%{direction: :tx | :rx, transport: :tcp | :rtu | :virtual, bytes: binary(), redacted?: false, summary: nil}` merged with `telemetry_context`.

```elixir
:telemetry.attach(
  "modbuv-rtt",
  [:modbuv, :request, :stop],
  fn _event, %{duration: duration}, metadata, _config ->
    rtt_us = System.convert_time_unit(duration, :native, :microsecond)

    IO.puts(
      "#{metadata.transport} #{metadata.slave}/#{metadata.fc} " <>
        "stage=#{metadata.stage} result=#{metadata.result} rtt=#{rtt_us}us"
    )
  end,
  nil
)
```

---

## Testing, Fuzzing & Examples

```bash
# Run the standard suite (hardware-tagged tests excluded)
mix test

# Fuzz protocol decoders, RTU framing, and synchronous callbacks (default 500 iterations)
mix run fuzz/fuzz_decoders.exs

# Run the end-to-end plant gateway demo and standalone examples (no hardware required)
mix run demos/plant_gateway_demo.exs
mix run examples/tcp_client.exs
mix run examples/rtu_virtual_bus.exs
mix run examples/custom_fc.exs
mix run examples/telemetry_observer.exs

# Run the full suite including the two RTU virtual-serial tests
socat -d -d pty,raw,echo=0,link=/tmp/modbuv_tnt0 pty,raw,echo=0,link=/tmp/modbuv_tnt1 &
MODBUV_TTY_MASTER=/tmp/modbuv_tnt0 MODBUV_TTY_SLAVE=/tmp/modbuv_tnt1 mix test --include hardware
```

---

## License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.
