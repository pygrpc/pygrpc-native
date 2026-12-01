# Changelog

All notable changes are listed here. The project follows
[semantic versioning](https://semver.org); see
[Compatibility](README.md#compatibility) for what that covers.

## 0.8.2 (2026-12-01)

### Changed

- Uncompressed native calls read request frames and write response frames
  directly instead of going through tonic's codec, which saves a copy of each
  message in each direction. Server CPU per call drops 2 to 10% for small calls
  and up to 64% for large messages. Compressed calls and the fallback are
  unchanged. (#169, #174)

### Fixed

- When one event in a batch can't be handed to Python, such as a request too
  large to copy into `bytes`, only its own call is ended, with
  `RESOURCE_EXHAUSTED` for a `MemoryError` and `INTERNAL` otherwise.
  `recv_batch()` used to raise and lose the whole batch. (#179)
- TCP listeners use a backlog of 4096 (capped by `net.core.somaxconn`) instead
  of 128, so a burst of new connections no longer waits for SYN retransmits.
  (#168)

## 0.8.1 (2026-11-20)

### Added

- `NativeGrpcFront` takes `max_receive_message_length`. A call whose message is
  larger ends with `RESOURCE_EXHAUSTED` as soon as its length prefix arrives.
  There's no limit by default. (#160)

### Fixed

- A handler that set details or trailing metadata the server can't send no
  longer leaves the call open until its deadline; the call ends with
  `INTERNAL`. `server()` also takes bytes in `set_details()` and `abort()` and
  `None` in `set_trailing_metadata()`, as `grpc.server()` does. (#145)
- `respond()`, `fail()`, `stream_send_initial_metadata()` and `stream_end()`
  end the call with `INTERNAL` when they can't use an argument, instead of
  raising and leaving it open. (#158)
- `server()` skips the handler of a call whose client left while it waited
  for a worker, as `grpc.server()` does. (#159)
- `server()` and `aio.server()` refuse a message over
  `max_receive_message_length` as soon as its length prefix arrives, as grpcio
  does, instead of after reading all of it. (#160)
- `stop(grace)` closes the listeners and sends GOAWAY right away, as grpcio
  does, so clients move new calls to other servers instead of getting
  `UNAVAILABLE` during the grace period. (#161)
- `auth_context()` gives every call its own dict, as grpcio does, so a handler
  that mutates it no longer leaks the change into later calls. (#142)
- Calls no longer fail with `INTERNAL` when `:authority` isn't a valid URI
  authority, such as the address list grpcio sends for an `ipv4:` target with
  more than one address. Empty values and ones with control characters are
  still rejected. (#162)
- Requests compressed with deflate are served instead of failing with
  `UNIMPLEMENTED`, as grpcio does. (#163)
- A compressed request is refused as soon as it decompresses past
  `max_receive_message_length`, as grpcio does, instead of after it has been
  decompressed in full. The error is grpcio's `Decompressed message larger
  than max`. `NativeGrpcFront` used to check only the compressed size and hand
  such a message to Python. (#164)

## 0.8.0 (2026-11-04)

### Added

- `add_secure_port()` works on `server()` and `aio.server()`, with credentials
  from the new `pygrpc_native.ssl_server_credentials()`, and `NativeGrpcFront`
  takes a `tls` argument. Building from the sdist now needs a C compiler. (#134)
- `auth_context()`, `peer_identities()` and `peer_identity_key()` show the
  client's certificate, as in grpcio. `NativeGrpcFront` users get a `PeerAuth`
  in the call details. (#136)

### Changed

- ASCII `bytes` values on keys that don't end in `-bin` are accepted and sent
  as text, as in grpcio. (#126)

### Fixed

- A response with invalid metadata now fails the call with `INTERNAL` instead
  of leaving the client hanging. (#126)
- `aio.server()` raises `grpc.aio.UsageError` where grpc.aio does: on a second
  `send_initial_metadata()` and on `start()` after `stop()`. `start()` on a
  running server now does nothing. (#129)

## 0.7.2 (2026-11-03)

### Changed

- `aio.server()` takes events on its event loop instead of a dispatch thread,
  which cuts its server CPU per call by about 27% in a unary echo. (#107)
- On `aio.server()`, small stream messages that handlers write after a wait,
  such as tokens from an LLM decode step, go to the Rust side together at the
  end of the loop iteration, so the ones for one connection can share a write.
  With 1024 streams this cuts server CPU per message by about 28%. (#115)

### Fixed

- `server()` takes `grpc.server()`'s `xds` argument; `xds=True` raises
  `NotImplementedError`. (#105)
- `peer()` of an IPv6 client is `ipv6:%5B...%5D:port`, as in grpcio. (#111)
- On `aio.server()`, a client leaving a stream whose writes were waiting for
  room could make the server drop other events that came with it, so a new
  call could wait until its deadline. (#117)

## 0.7.1 (2026-10-31)

### Fixed

- A handler that passed a plain int to `set_code()` or `abort()` left the call
  hanging until the client's deadline. The sync server now sends `UNKNOWN` for
  it and the aio server sends the int's status code, as grpcio's servers do.

## 0.7.0 (2026-10-30)

### Added

- `NativeGrpcFront(ordered=True)` hands a connection's calls to Python in the
  order the client started them. Without it, calls sent back to back on one
  connection can arrive out of order. (#89)

## 0.6.1 (2026-10-29)

### Changed

- A server-streaming call queues messages until they add up to 256 KiB
  before the handler waits for the client, instead of queueing one message.
  Streams of small messages use much less server CPU; a message over 256 KiB
  still goes alone, and a client that stops reading still stops the handler.
  (#85)
- On `aio.server()`, a stream write that has to wait for room waits on the
  event loop instead of a worker thread. (#83)

## 0.6.0 (2026-10-29)

### Added

- `server()` and `aio.server()` take `maximum_concurrent_rpcs`. Calls over the
  limit get `RESOURCE_EXHAUSTED`, as with grpcio, and the methods on the
  fallback server count against the same limit. (#73, #75)
- Unary and server-streaming methods added only with `add_generic_rpc_handlers`,
  as in code generated by grpcio-tools before 1.64, are served natively instead
  of by the fallback server. (#77)

### Fixed

- `stop()` with a grace period could drop the response of a call that had just
  finished, and the client got `UNAVAILABLE`. Closing now waits briefly for
  calls in flight to finish sending. (#81)

## 0.5.2 (2026-10-28)

### Fixed

- On grpcio 1.64 through 1.83, the aio server answered client-streaming and
  bidirectional methods of generated code with `UNIMPLEMENTED`. They now reach
  the grpcio fallback. (#69)

## 0.5.1 (2026-10-27)

### Fixed

- `from pygrpc_native import aio`, and `pygrpc_native.aio` after a plain
  `import pygrpc_native`, no longer fail with `RecursionError`. (#61)

## 0.5.0 (2026-10-27)

Everything here is an addition, so code written for 0.4 keeps working.

### Added

- `server()` and `aio.server()` take `grpc.so_reuseport` set to 1, so several
  processes can serve one port, and `NativeGrpcFront` a matching `reuse_port`
  argument. It stays off unless asked for. (#57)

## 0.4.0 (2026-10-27)

`server()` and `aio.server()` now take the interceptors and options grpcio
servers commonly pass. Code written for 0.3 keeps working; the changes in
behavior below bring the servers closer to grpcio.

### Added

- `server()` and `aio.server()` take grpcio server interceptors. (#39)
- `server()` and `aio.server()` take the `grpc.keepalive_time_ms`,
  `grpc.keepalive_timeout_ms` and `grpc.keepalive_permit_without_calls`
  options, and `NativeGrpcFront` the matching `keepalive_*` arguments. (#47)
- `server()` and `aio.server()` take `grpc.max_concurrent_streams`, and
  `NativeGrpcFront` a matching `max_concurrent_streams` argument. (#51)
- `server()` and `aio.server()` take `grpc.max_metadata_size` and
  `grpc.absolute_max_metadata_size`, and `NativeGrpcFront` a matching
  `max_metadata_size` argument. (#51)
- `server()` and `aio.server()` ignore options they don't take, as grpcio
  does, such as options only clients read, `grpc.max_message_length` and
  `grpc.http2.max_frame_size`, and values that aren't integers. Only options
  asking for something the server can't do, such as closing connections by
  age or compressing responses, still raise an error. (#47, #51)
- `metrics()` also reports each call's sent and received message bytes,
  like gRFC A66's `grpc.server.call.sent_total_compressed_message_size` and
  `rcvd_total_compressed_message_size`, under the new keys `size_bounds`,
  `sent` and `rcvd`. (#37)

### Changed

- Like grpc-core, the keepalive ping now waits until a connection has
  received nothing for the keepalive time, so busy connections aren't
  pinged. (#47)

### Fixed

- Handlers that aren't coroutines get grpcio's sync context on
  `aio.server()`, so calling `abort()` from them ends the call with that
  status instead of INTERNAL. (#51)
- `aio.server()` encodes responses as grpc.aio does: a handler's `None` goes
  out as an empty message when there's no serializer, and a response that
  fails to serialize ends the call with UNKNOWN, like any other error in the
  handler, instead of INTERNAL. (#51)
- `server()` and `aio.server()` ignore a message size limit that isn't an
  integer, as grpcio does, instead of converting it. (#47)
- grpcio clients can call a Unix socket server without setting
  `grpc.default_authority`. This uses a patched copy of the `http` crate
  until hyperium/http#836 is fixed upstream. (#35)

## 0.3.0 (2026-10-26)

Everything here is an addition, so code written for 0.1 and 0.2 keeps working.

### Added

- `NativeGrpcFront(metrics=True)` and `metrics()`: call counts and latencies
  per method and status, recorded in Rust without the GIL. The keys
  `metrics()` returns are covered by the compatibility promise. (#29, #31)

### Changed

- The low-level API reference moved from the README to
  [docs/low-level-api.md](docs/low-level-api.md). (#31)

## 0.2.0 (2026-10-25)

Everything here is an addition, so code written for 0.1 keeps working.

### Added

- `pygrpc_native.server()` and `pygrpc_native.aio.server()` take the same
  arguments as `grpc.server()` and `grpc.aio.server()` and serve grpcio-tools
  generated servicers unchanged. Status codes, metadata, deadlines and
  cancellation behave as in grpcio, and the aio server runs on uvloop too.
  (#17, #18, #20)
- Methods the front doesn't serve itself, such as client-streaming and
  bidirectional methods or server reflection, go to a grpcio server behind it.
  (#19)
- `NativeGrpcFront` can require a bearer token (`bearer_token_sha256`,
  `unauthenticated_message`). Calls without one are rejected in Rust before
  they reach Python. (#23)
- `call_details` and `recv_batch_details()` report each call's request
  metadata, peer and deadline. (#10)
- `add_methods()` registers methods after the front is bound. (#11)
- `stream_try_send()` for callers that can't block, such as an event loop.
  (#12)
- `respond()`, `fail()` and `stream_end()` take response metadata, and `fail()`
  can send `grpc-status-details-bin`. (#13)
- `delay_stream_headers` and `stream_send_initial_metadata()` hold a stream's
  headers back until its first message. (#14)
- With `call_details`, a cancelled unary call or one that misses its deadline
  is reported as an `EVENT_CANCEL`. (#16)

### Changed

- The extension module moved to `pygrpc_native._native`, so the
  `pygrpc_native.pygrpc_native` attribute is gone. Import names from
  `pygrpc_native` as before. (#15)

## 0.1.0 (2026-10-24)

First release: `NativeGrpcFront`, a gRPC server whose HTTP/2 and gRPC work
runs in Rust, outside the GIL. Unary and server-streaming methods, gzip
requests, deadlines and batched calls to Python. abi3 wheels for CPython 3.10
and later on Linux (x86_64, aarch64) and macOS (arm64, x86_64).
