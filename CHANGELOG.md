# Changelog

## 0.1.18 - 2026-12-21

### Fixes
- **RTU Master Deadline Resynchronization (`Modbuv.Rtu.Master`)**:
  - Added a final in-memory buffer resynchronization scan (`:final` phase in `scan_buffer/8`) on both timeout paths (`remaining <= 0` and empty read `{:ok, ""}`) so that a valid complete exception or response frame following an incomplete/stale matching header is recovered instead of being misreported as `{:error, :timeout}`.
  - Preserves exact non-premature waiting while receiving (e.g., 8-byte shared prefix vs 85-byte normal reply), preserves real transport I/O errors, emits raw RX telemetry only for the selected frame, and tracks `dropped_bytes` / `crc_errors` accurately.
  - Added comprehensive passive and active regression tests in `test/modbuv/rtu_master_resync_test.exs` (including VirtualBus real-clock repro, all 128 paired 8/85-byte splits, boundary cases, and fixed-seed multi-FC replay).

## 0.1.17 - 2026-12-14

### Performance, Reliability & Telemetry
- **O(1) Unit Existence Check in `Modbuv.Model.Shared`**:
  - Added `Modbuv.Model.Shared.has_unit?/2` and `Modbuv.Model.Shared.unit_ids/1` and updated TCP server handlers and `Modbuv.Rtu.Slave` to avoid copying the entire register/coil map on every request.
- **TCP Server Connection Rejection Telemetry & Accept Backoff**:
  - Emitted `[:modbuv, :tcp, :server, :connection, :rejected]` (with `reason`, `max_children`, and `telemetry_context`) when `Modbuv.Tcp.Server` rejects connections at `max_children`, and added bounded backoff (`50ms..500ms`) on transient `:gen_tcp.accept/1` errors.
- **TCP Server Handler Buffer Bounds & Backpressure Error Handling**:
  - Added configurable `:max_buffer_bytes` (default `65_536`) on `Modbuv.Tcp.Server` handlers and explicit `:inet.setopts/2` error handling.
- **Raw Frame Telemetry on Decode Errors**:
  - Emitted `[:modbuv, :raw_frame]` with `decode_error: true` and `reason` on corrupted MBAP headers in `Modbuv.Tcp.Client` and `:ecrc` frames in `Modbuv.Rtu.Slave` when raw frame capture is enabled.

## 0.1.16 - 2026-12-07

### Features & Fixes
- **TCP Server Peer Tracking & Connection Callback**:
  - Added ETS-backed active peer tracking to `Modbuv.Tcp.Server` with `Server.client_count/1` and `Server.clients/1`.
  - Added optional `connection_callback: (event, peer -> any())` startup option on `Modbuv.Tcp.Server.start_link/2`, invoking `(:connected | :disconnected, %{ip: ip, port: port})` while removing the peer from the ETS table before delivering `:disconnected`.
- **TCP Client Timeout & Latency Hardening**:
  - Passed `:infinity` as the `GenServer.call` timeout for `Modbuv.Tcp.Client.connect/1` and `confirmation/1` so configured socket timeouts above 5,000 ms no longer raise GenServer call exits or leave passive clients stuck in `:busy`.
  - Enabled `nodelay: true` (`TCP_NODELAY`) on outbound TCP client sockets to avoid Nagle delays on small Modbus request frames.
- **Modbus Spec Multi-Write Quantity Limits**:
  - Enforced Modbus V1.1b3 multi-write bounds (`1..1,968` bits for FC15/bit multi-writes and `1..123` registers for FC16/register multi-writes) in both `Modbuv.Codec` request packing and `Modbuv.Tcp.Server` / `Modbuv.Rtu.Slave` request callback validation (returning `0x03` `:einval`).
- **RTU Serial Error & Unplug Resilience**:
  - Updated `Modbuv.Rtu.Master.open/1` to return `{:error, reason}` when opening the serial port fails instead of always returning `:ok`.
  - Handled fatal serial I/O errors (`:eio`, `:ebadf`, `:enodev`, `:enxio`, `:epipe`, `:closed`) by closing the port in `Modbuv.Rtu.Master` and stopping `Modbuv.Rtu.Slave` with `{:serial_error, reason}` so supervising gateways detect USB-RS485 disconnects promptly.

## 0.1.15 - 2026-12-06

- Added default-off, opt-in raw wire frame telemetry `[:modbuv, :raw_frame]` via `Modbuv.Telemetry.set_raw_frame/1` and `Modbuv.Telemetry.set_raw_frame_owner/1` across `Modbuv.Tcp.Client`, `Modbuv.Tcp.Server`, `Modbuv.Rtu.Master`, and `Modbuv.Rtu.Slave` (including `:virtual` transport), merging `telemetry_context` underneath native metadata (`direction: :tx | :rx`, `transport`, `bytes`, `redacted?: false`, `summary`).

## 0.1.14 - 2026-12-04

- Added per-unit function-code maps for TCP request decoding and RTU framing and decoding.
- Synchronous read and write callbacks can return `:illegal_function` to send Modbus exception 01.
- Apply read quantity limits by mapped region on TCP and RTU, including custom function codes.
- Added optional `telemetry_context` metadata passthrough across `Modbuv.Tcp.Client`, `Modbuv.Tcp.Server` (including per-connection handlers), `Modbuv.Rtu.Master`, `Modbuv.Rtu.Slave`, and per-request `Client.request/3` & `Master.request/3` options, merged underneath native library fields.

## 0.1.13 - 2026-12-03

### Features
- Added synchronous `:read_callback` and `:write_callback` options to TCP Server and RTU Slave. Both support all four regions and use `fc_map` for standard and custom function codes.
- Added per-request local model fallback with `:default` and exception mapping for callback errors. The existing `:read_registers` option remains available.
- RTU broadcast writes invoke the write callback for each configured unit and remain silent on the bus.
- Extended the fuzz harness with standard and custom function-code seeds and randomized callback results across all four regions.

## 0.1.12 - 2026-12-03

### Features & Fixes
- **RTU Slave Live Register Read Callback (`read_registers`)**: Added the same optional `:read_registers` 1-arity callback to `Modbuv.Rtu.Slave.start_link/2` as `Modbuv.Tcp.Server` for serving live snapshot FC03/FC04 reads with full return validation, `0x02`/`0x04` exception mapping, and error isolation.
- **RTU Slave Framing, Broadcast & Configure Hardening**:
  - Decoupled standard FC15/FC16 multi-write framing in `Modbuv.Rtu.Framer` from the execution whitelist so read-only slaves frame incoming FC15/FC16 requests and reply `0x01` (`:efun`) instead of dropping on CRC mismatch.
  - Implemented RTU Slave broadcast write (`slave = 0`) fan-out across all hosted unicast units while keeping the bus silent.
  - Checked `transport.configure/2` result in `Slave.set_fc_map/3` so configure failures return `{:error, reason}` and preserve the previous `fc_map`.
  - Emitted `[:modbuv, :server, :request, :stop]` on RTU Slave `:ecrc` bad-frame drops.
- **RTU Master Async Generation Isolation**: Added `generation` and `req_ref` to `Modbuv.Rtu.Master`, settling inflight active requests on `close/1` and `configure/2`, ignoring stale async completions, and adding optional `:retry_quiet_ms`.
- **TCP Client Active/Passive Hardening**: Skipped occupied `transid`s on wraparound with configurable `:max_inflight` (`:busy` protection), validated response `unit`/`fc` before removing pending requests, notified `d_pid` per inflight request on disconnect, emitted `:cancelled` Telemetry stops on `flush/1`, and enforced MBAP `length in 2..254` on passive reads.
- **TCP Server Synchronous `set_fc_map/3`**: Backed `Modbuv.Tcp.Server` `fc_map` with a `:protected` `read_concurrency: true` ETS table so runtime whitelist updates take effect immediately for both existing and newly accepted connections.
- **VirtualBus Link-Down Detection**: Monitored `VirtualBus` in `Transport.Virtual` and returned `{:error, :closed}` from `VirtualBus.broadcast/3` / `read/2` when the bus stops, enabling fast failure and clean recovery after reopen.

## 0.1.11 - 2026-12-03

### Features & Fixes
- **TCP Server Live Register Read Callback (`read_registers`)**: Added optional `:read_registers` 1-arity callback to `Modbuv.Tcp.Server.start_link/2` for serving live snapshot FC03/FC04 reads once per request without pre-populating register addresses in the in-memory model. Validates return shape/values, maps `:illegal_data_address` → `0x02` (`:eaddr`), `:server_device_failure` / invalid returns / exceptions → `0x04` (`:edevice`), and keeps the TCP connection alive after callback errors.
- **FC03 / FC04 Range Validation (Modbus V1.1b3 §6.3, §6.4)**: Enforced `1..125` register read quantity (`0x03` `:einval` for `0` or `> 125`) and 16-bit address space bounds (`address + quantity <= 65_536`, `0x02` `:eaddr` on overflow) prior to invoking callbacks or reading the model, on both TCP Server and RTU Slave.
- **TCP Unknown Unit Policy (`unknown_unit`)**: Added optional `unknown_unit: :ignore | :gateway_target_failed_to_respond` (default `:ignore`) to `Modbuv.Tcp.Server`, returning `0x0B` (`:egtarg`) with preserved transaction ID, unit ID, and exception function code when enabled.

## 0.1.10 - 2026-12-03

### Improvements
- **RTU Master Idempotent Open**: `Modbuv.Rtu.Master.open/1` now returns `:ok` without reopening when already `:open`, preventing accidental `:ebusy` transitions.
- **RTU Slave Request Telemetry**: `Modbuv.Rtu.Slave` now emits `[:modbuv, :server, :request, :stop]` (with `transport: :rtu, role: :slave, tty`) for normal responses, whitelist rejections (`:efun`), address exceptions (`:eaddr`), and serial write failures.
- **TCP Server Resilience**: Hardened `accept_loop` against `:max_children` and immediate client disconnect errors so individual connection failures cannot crash the server, fixed `Supervisor` forwarding of `sup_opts` (`:max_children`, `:max_restarts`, `:max_seconds`), and added optional `:idle_timeout` (default `:infinity`) to reclaim idle TCP connections without disrupting slow-polling SCADA masters.
- **TCP Client Guardrails**: Added passive-mode `:busy` guard when a request is already in flight and per-request timeout cleanup in active mode (delivering `{:error, :timeout}` and emitting a single `request:stop`).
- **VirtualBus Atom Safety**: Resolved `"virtual:<name>"` / `"loopback:<name>"` bus names via `:global` term keys without dynamically calling `String.to_atom/1`.

## 0.1.9 - 2026-12-03

### Features
- **TCP Server Local Bind IP (`bind_ip`)**: Added optional `:bind_ip` parameter to `Modbuv.Tcp.Server.start_link/2` supporting IPv4/IPv6 tuples and IP strings (`{127, 0, 0, 2}`, `{0, 0, 0, 0}`, `"127.0.0.1"`). Returns explicit `{:error, {:invalid_bind_ip, _}}` on invalid format and preserves OS bind errors (e.g. `:eaddrnotavail`).
- **Explicit Function-Code Whitelist (`fc_map_mode: :replace`)**: Added `Modbuv.FcMap.replace/1` and `fc_map_mode: :merge | :replace` (default `:merge`) to `Modbuv.Tcp.Server` and `Modbuv.Rtu.Slave` (and `mode:` option on `set_fc_map/3`). Enables strict read-only whitelists (e.g. FC03/FC04 only) where omitted write codes return Modbus exception `0x01` (`:efun`), and explicit empty whitelists reject all function codes.
- **Atomic Local Register Updates (`put_registers/5`)**: Added `Server.put_registers/5` and `Slave.put_registers/5` (backed by `Modbuv.Model.put_registers/5`) to atomically update contiguous `:hr` or `:ir` register blocks directly in the local model, independent of `fc_map`, with full unit/region/address/16-bit value validation.
- **Server & Model Telemetry**: Added `[:modbuv, :server, :listen, :stop]`, `[:modbuv, :server, :request, :stop]`, and `[:modbuv, :model, :put_registers, :stop]` events.

## 0.1.8 - 2026-12-02

### Telemetry & Diagnostics
- **Connection & Serial Lifecycle Events**:
  - Added `[:modbuv, :connection, :connect, :stop]` for TCP connect attempts (`connection_id`, `host`, `port`, `result`, `reason`, `duration`).
  - Added `[:modbuv, :connection, :closed]` emitted once when an established TCP connection closes (`reason`: `:local_close`, `:peer_closed`, `{:tcp_error, r}`, `{:send_error, r}`, or `:protocol_error`, plus `inflight_count`).
  - Added `[:modbuv, :serial, :open, :stop]` for RTU Master/Slave serial open attempts with normalized `reason` (`:permission_denied`, `:not_found`, `:busy`, `:invalid_device`) and `raw_reason` while preserving existing public return contracts.
- **Unified Request Lifecycle & Terminal Classification**:
  - Aligned `Modbuv.Tcp.Client` and `Modbuv.Rtu.Master` so `[:modbuv, :request, :start]` fires before entering transport send and every started request emits `[:modbuv, :request, :stop]` **exactly once** (including send failures and active-mode disconnects).
  - Added `stage` (`:send | :response`), subdivided `result` (`:ok | :timeout | :exception | :closed | :error`), and `exception_code` on `[:modbuv, :request, :stop]`.
- **Correlation & RTU Framing Diagnostics**:
  - Added `start_address` and `quantity` to request metadata, `connection_id` (configurable via `:connection_id`) and `transaction_id` for TCP, and `tty` for RTU.
  - Added per-request `crc_errors` and `dropped_bytes` measurements on RTU Master `[:modbuv, :request, :stop]` events.

## 0.1.7 - 2026-11-30

- Added protocol decoder fuzzing harness (`fuzz/fuzz_decoders.exs`), standalone runnable `examples/`, end-to-end `demos/plant_gateway_demo.exs`, GitHub Actions CI workflow, and `SECURITY.md`.

## 0.1.6 - 2026-11-27

- Updated dependency version constraints (`circuits_uart ~> 1.7`, `telemetry ~> 1.4`, `ex_doc ~> 0.40`).

## 0.1.5 - 2026-11-23

- **RTU Slave ID & Framing Hardening**:
  - Enforced RTU slave address bounds (`1..247` unicast, `0` write-only broadcast) while keeping `0..255` for TCP.
  - Added sliding-window resynchronization in `Modbuv.Rtu.Master` to discard stale other-slave frames and leading bus noise within the request deadline.
  - Added immediate return (with optional `:turnaround_delay`) for RTU broadcast writes (`slave = 0`).

## 0.1.4 - 2026-11-17

- **TCP Client Passive Timeout Resilience**: Kept the TCP socket open on passive confirmation timeout instead of closing it, and drained stale responses with mismatched transaction IDs on subsequent requests.

## 0.1.3 - 2026-11-12

- Fixed invalid `Modbuv.Rtu.Telemetry` alias in `Modbuv.Rtu.Master`, eliminated duplicate owner dispatch in `Modbuv.Rtu.Transport.Virtual`, and resolved struct update compiler warnings.

## 0.1.2 - 2026-11-12

- Added pluggable `Modbuv.Rtu.Transport` behaviour (`Transport.UART`, `Transport.Virtual`) and in-memory `Modbuv.Rtu.VirtualBus` for hardware-free RTU simulation and testing.

## 0.1.1 - 2026-11-08

- Added `Modbuv.FcMap.merge/2`, runtime `set_fc_map/2` for TCP Server and RTU Slave, `:server_exception` / `:slave_exception` notifications, and flexible TCP custom write parsing.

## 0.1.0 - 2026-10-31

### Features
- **Numeric Function-Code Driven**: API driven directly by numeric function codes (`1..127`), without hardcoding fixed operation atoms.
- **Universal Frame Model**: Unified `{slave, {fc, direction, width}, address, argument}` frame tuple across all roles.
- **Modbus TCP**:
  - `Modbuv.Tcp.Client`: Supports both passive (synchronous) and active (asynchronous event streaming) modes, stream MBAP deframing, unit ID validation, and stale response isolation.
  - `Modbuv.Tcp.Server`: Connection-per-handler architecture using `DynamicSupervisor`, in-memory shared data model, clean port collision stop, and active owner notifications.
- **Modbus RTU**:
  - `Modbuv.Rtu.Master`: In-flight serialization with `:busy` protection, automatic response length derivation, and fault-tolerant UART I/O.
  - `Modbuv.Rtu.Slave`: Integrated with `Circuits.UART.Framing`, dynamic frame length derivation via `fc_map`, automatic sliding-window byte resync, and safe `rx_framing_timeout` merging.
- **Custom Function Codes (`FcMap`)**: Extensible registry supporting vendor function codes with customizable direction, width, address region, and single/multi write layout.
- **In-Memory Model & Shared Agent**: Atomic multi-address writes, pure `Modbuv.Model` operations, and thread-safe `Modbuv.Model.Shared` Agent.
- **Helpers**:
  - `Modbuv.CRC`: Fast, table-driven CRC16 calculation.
  - `Modbuv.IEEE754`: 32-bit float conversions with big-endian (`:be`) and little-endian (`:le`) word order support.
  - Comprehensive exception mapping covering standard codes (1..11) and vendor/zero codes.
