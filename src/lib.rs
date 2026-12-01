// SPDX-License-Identifier: Apache-2.0
//! A native gRPC front for Python servers.
//!
//! The grpcio Python server spends most of each small RPC in its own Python
//! layer, all under the GIL. This module does the HTTP/2 and gRPC framing on
//! tokio threads instead and hands Python each call as an event: an id, the
//! method, the request bytes and who sent it.
//! Python still decodes the protobuf and runs the handler, so the wire format,
//! the clients and the handlers stay exactly as they are.

mod metrics;
mod server;

use std::net::ToSocketAddrs;
use std::os::unix::fs::FileTypeExt;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use crossbeam_channel::{Receiver, RecvTimeoutError, TryRecvError};
use pyo3::exceptions::{PyMemoryError, PyOSError, PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::pybacked::PyBackedBytes;
use pyo3::types::{PyBytes, PyDict, PyList, PyTuple};
use tokio::runtime::Runtime;
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::watch;
use tonic::metadata::{
    AsciiMetadataKey, AsciiMetadataValue, BinaryMetadataKey, BinaryMetadataValue, MetadataMap,
};
use tonic::{Code, Status};

use server::{
    accept_loop, AddMethodsError, Answer, BearerAuth, CallDetails, ClientKey, ConnectionSettings,
    Event, Keepalive, Listener, MetadataValue, Payload, Shared, CALL_DRAIN_TIMEOUT,
    CONNECTION_DRAIN_TIMEOUT, MAX_RESOLVED,
};

const RUNTIME_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(2);

const EVENT_CALL: u8 = 0;
const EVENT_CANCEL: u8 = 1;
const EVENT_RESOLVE: u8 = 2;
const EVENT_WRITABLE: u8 = 3;
const EVENT_REFUSED: u8 = 4;
const STREAM_SENT: u8 = 0;
const STREAM_FULL: u8 = 1;
const STREAM_CLOSED: u8 = 2;
const STREAM_PARKED: u8 = 3;

struct Running {
    runtime: Runtime,
    listeners: Vec<Listener>,
    tls: Option<tokio_rustls::TlsAcceptor>,
    shutdown: watch::Sender<bool>,
}

/// The certificate a client connected with, as grpcio's context shows it.
#[pyclass(module = "pygrpc_native", frozen)]
struct PeerAuth(Arc<server::tls::PeerAuth>);

#[pymethods]
impl PeerAuth {
    /// Like ``ServicerContext.auth_context()``.
    fn auth_context<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let context = PyDict::new(py);
        for (key, value) in &self.0.properties {
            let value = PyBytes::new(py, value);
            match context.get_item(key)? {
                Some(values) => values.cast::<PyList>()?.append(value)?,
                None => context.set_item(key, PyList::new(py, [value])?)?,
            }
        }
        Ok(context)
    }

    /// Like ``ServicerContext.peer_identity_key()``.
    fn peer_identity_key(&self) -> &'static str {
        self.0.identity_key
    }
}

/// The `tls` argument of `NativeGrpcFront`.
type TlsArgs = (Vec<u8>, Vec<u8>, Option<Vec<u8>>, bool);

/// A gRPC server whose calls are answered from Python by call id.
///
/// Args:
///     target: ``host:port``, ``unix:path`` or ``unix:///path``. Port 0 picks
///         a free port. A host is bound on every address it resolves to.
///     methods: ``(path, server_streaming)`` for every method, where path is
///         ``/package.Service/Method``. The method id passed to Python is the
///         index in this list.
///     io_threads: Number of tokio threads doing HTTP/2 work.
///     client_key_metadata: Request metadata key whose value is passed to
///         Python as the client key, or None to always pass the peer address.
///         Calls without it also get the peer address.
///     call_details: Collect each call's request metadata, peer and deadline
///         for ``recv_batch_details``, and also send a cancel event when a
///         unary call ends (client cancel or deadline) before it is answered.
///     delay_stream_headers: Send a stream's response headers with its first
///         message or ``stream_send_initial_metadata``, as grpcio does,
///         instead of when the call starts.
///     bearer_token_sha256: SHA-256 digests of the accepted bearer tokens.
///         When set, a call without ``authorization: Bearer <token>`` for
///         one of them ends with UNAUTHENTICATED before it reaches Python or
///         the fallback.
///     unauthenticated_message: The status message of those calls.
///     metrics: Count calls, their latency and message sizes per method and
///         status, for ``metrics()``. Recorded on the tokio threads, without the GIL.
///     keepalive_time_ms: Ping a connection that has received nothing for
///         this long, to check that the client is still there; 2147483647
///         (INT_MAX, as in grpc-core) or more never pings.
///     keepalive_timeout_ms: How long to wait for a ping's answer before
///         closing the connection.
///     keepalive_permit_without_calls: Also ping connections with no calls
///         in flight. grpc-core servers don't.
///     max_concurrent_streams: How many calls a client may have open on one
///         connection; it waits for one to finish before starting more.
///         hyper's server default is 200, but an engine keeps lookups and
///         transfers in flight on one connection.
///     max_metadata_size: The most request metadata, in bytes, a call may
///         carry; a call with more is refused. Counted as HTTP/2 counts a
///         header list, as grpc-core does.
///     reuse_port: Set SO_REUSEPORT on TCP listeners, so several processes
///         can serve one port. On Linux the kernel spreads connections
///         across them. Ignored for Unix sockets.
///     ordered: Hand a connection's calls to Python in the order the client
///         started them. Each call waits until the ones before it have
///         arrived in full or ended.
///     tls: Serve over TLS: ``(private_key, certificate_chain,
///         root_certificates, require_client_auth)``, all PEM bytes but the
///         last. ``root_certificates`` may be None unless client certificates
///         are required. None serves plaintext.
///     max_receive_message_length: The largest request message a native
///         method takes, in bytes. A call with a larger message ends with
///         RESOURCE_EXHAUSTED as soon as its length prefix arrives, without
///         reading the rest of it, and a compressed one also as soon as it
///         decompresses past the limit. Calls to the fallback aren't
///         checked. None (the default) has no limit.
///
/// Raises:
///     OSError: If the address cannot be bound.
///     ValueError: If ``client_key_metadata`` is not a valid metadata key,
///         ``bearer_token_sha256`` is empty or has a digest that isn't 32 bytes,
///         a keepalive time is 0, or ``tls`` can't be used.
#[pyclass(module = "pygrpc_native", frozen)]
struct NativeGrpcFront {
    shared: Arc<Shared>,
    events: Receiver<Event>,
    running: Mutex<Option<Running>>,
    handle: tokio::runtime::Handle,
    bound_port: u16,
    socket_path: Option<PathBuf>,
}

#[pymethods]
impl NativeGrpcFront {
    #[new]
    #[pyo3(signature = (
        target,
        methods,
        io_threads=2,
        client_key_metadata=None,
        call_details=false,
        delay_stream_headers=false,
        bearer_token_sha256=None,
        unauthenticated_message="Unauthenticated",
        metrics=false,
        keepalive_time_ms=7_200_000,
        keepalive_timeout_ms=20_000,
        keepalive_permit_without_calls=true,
        max_concurrent_streams=1024,
        max_metadata_size=16384,
        reuse_port=false,
        ordered=false,
        tls=None,
        max_receive_message_length=None,
    ))]
    // Python keyword arguments.
    #[allow(clippy::too_many_arguments)]
    fn new(
        target: &str,
        methods: Vec<(String, bool)>,
        io_threads: usize,
        client_key_metadata: Option<String>,
        call_details: bool,
        delay_stream_headers: bool,
        bearer_token_sha256: Option<Vec<Vec<u8>>>,
        unauthenticated_message: &str,
        metrics: bool,
        keepalive_time_ms: u64,
        keepalive_timeout_ms: u64,
        keepalive_permit_without_calls: bool,
        max_concurrent_streams: u32,
        max_metadata_size: u32,
        reuse_port: bool,
        ordered: bool,
        tls: Option<TlsArgs>,
        max_receive_message_length: Option<usize>,
    ) -> PyResult<Self> {
        if io_threads == 0 {
            return Err(PyValueError::new_err("io_threads must be greater than 0"));
        }
        if keepalive_time_ms == 0 || keepalive_timeout_ms == 0 {
            return Err(PyValueError::new_err(
                "keepalive_time_ms and keepalive_timeout_ms must be greater than 0",
            ));
        }
        let keepalive = Keepalive {
            time: (keepalive_time_ms < i32::MAX as u64)
                .then(|| Duration::from_millis(keepalive_time_ms)),
            timeout: Duration::from_millis(keepalive_timeout_ms),
            without_calls: keepalive_permit_without_calls,
        };
        if let Some(key) = &client_key_metadata {
            // Metadata keys arrive lowercased, so an uppercase key never matches.
            let valid =
                http::HeaderName::from_bytes(key.as_bytes()).is_ok_and(|name| name.as_str() == key);
            if !valid {
                return Err(PyValueError::new_err(format!(
                    "invalid client_key_metadata: {key:?}"
                )));
            }
        }
        let bearer_auth = match bearer_token_sha256 {
            None => None,
            Some(digests) if digests.is_empty() => {
                return Err(PyValueError::new_err(
                    "bearer_token_sha256 must not be empty; pass None to accept every call",
                ));
            }
            Some(digests) => {
                let digests = digests
                    .into_iter()
                    .map(|digest| <[u8; 32]>::try_from(digest.as_slice()))
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|_| {
                        PyValueError::new_err("bearer_token_sha256 digests must be 32 bytes")
                    })?;
                Some(BearerAuth::new(digests, unauthenticated_message.to_owned()))
            }
        };
        let tls = tls
            .map(|(key, chain, root, require_client_auth)| {
                server::tls::acceptor(&key, &chain, root.as_deref(), require_client_auth)
            })
            .transpose()
            .map_err(|err| PyValueError::new_err(format!("invalid tls: {err}")))?;
        let os_error = |err: std::io::Error| {
            PyOSError::new_err((err.raw_os_error().unwrap_or(0), format!("{target}: {err}")))
        };
        // Bind before starting any thread, so a failed bind leaves none behind.
        let bound = bind(target, reuse_port).map_err(os_error)?;
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(io_threads)
            .thread_name("grpc-native-io")
            .enable_all()
            .build()
            .map_err(|err| PyRuntimeError::new_err(format!("tokio runtime: {err}")))?;
        let listeners = {
            let _entered = runtime.enter();
            bound
                .listeners
                .into_iter()
                .map(StdListener::into_tokio)
                .collect::<std::io::Result<Vec<_>>>()
                .map_err(os_error)?
        };
        let (sender, events) = crossbeam_channel::unbounded();
        let (shutdown, _) = watch::channel(false);
        Ok(NativeGrpcFront {
            shared: Arc::new(Shared::new(
                methods,
                sender,
                client_key_metadata,
                call_details,
                delay_stream_headers,
                bearer_auth,
                ConnectionSettings {
                    keepalive,
                    max_concurrent_streams,
                    max_metadata_size,
                    max_receive_message_length,
                },
                metrics.then_some(io_threads),
                ordered,
            )),
            events,
            handle: runtime.handle().clone(),
            running: Mutex::new(Some(Running {
                runtime,
                listeners,
                shutdown,
                tls,
            })),
            bound_port: bound.port,
            socket_path: bound.socket_path,
        })
    }

    /// The bound TCP port; 1 for a Unix socket, as grpcio reports it.
    #[getter]
    fn bound_port(&self) -> u16 {
        self.bound_port
    }

    /// Forward calls to methods not in ``methods`` to a grpcio server
    /// listening on the Unix socket ``path``. Call before ``start()``.
    ///
    /// Raises:
    ///     RuntimeError: If a fallback is already set.
    fn set_fallback(&self, path: PathBuf) -> PyResult<()> {
        if self.shared.set_fallback(path) {
            Ok(())
        } else {
            Err(PyRuntimeError::new_err("fallback already set"))
        }
    }

    /// Register more ``(path, server_streaming)`` methods before ``start()``
    /// and return their ids, which follow the ones already registered.
    ///
    /// Raises RuntimeError after ``start()`` or ``close()``, and ValueError
    /// for a path that is already registered.
    fn add_methods(&self, methods: Vec<(String, bool)>) -> PyResult<Vec<u32>> {
        if self.running.lock().unwrap().is_none() {
            return Err(PyRuntimeError::new_err("server is closed"));
        }
        self.shared.add_methods(methods).map_err(|err| match err {
            AddMethodsError::Started => PyRuntimeError::new_err("server already started"),
            AddMethodsError::Duplicate(path) => {
                PyValueError::new_err(format!("method {path} is already registered"))
            }
        })
    }

    /// Internal to ``server()`` and ``aio.server()``: ask with _EVENT_RESOLVE
    /// (resolve id, path) before forwarding an unknown method. Before ``start()``.
    #[pyo3(name = "_resolve_unknown_methods")]
    fn resolve_unknown_methods(&self) -> PyResult<()> {
        if self.shared.resolve_unknown_methods() {
            Ok(())
        } else {
            Err(PyRuntimeError::new_err("server already started"))
        }
    }

    /// Internal to ``server()`` and ``aio.server()``: send _EVENT_REFUSED
    /// (call id, method id) with the call's details when a call is refused
    /// for its message size, so interceptors still see it. Before ``start()``.
    #[pyo3(name = "_report_refused_calls")]
    fn report_refused_calls(&self) -> PyResult<()> {
        if self.shared.report_refused_calls() {
            Ok(())
        } else {
            Err(PyRuntimeError::new_err("server already started"))
        }
    }

    /// Answers _EVENT_RESOLVE: serve natively as ``method_id``, or forward
    /// with None. Native answers are always remembered.
    #[pyo3(
        name = "_resolved",
        signature = (resolve_id, method_id, server_streaming=false, remember=true)
    )]
    fn resolved(
        &self,
        resolve_id: u64,
        method_id: Option<u32>,
        server_streaming: bool,
        remember: bool,
    ) -> PyResult<bool> {
        self.shared
            .resolved(
                resolve_id,
                method_id.map(|id| (id, server_streaming)),
                remember,
            )
            .map_err(PyValueError::new_err)
    }

    /// Start accepting connections.
    ///
    /// Raises:
    ///     RuntimeError: If the server was already started or closed.
    fn start(&self) -> PyResult<()> {
        let mut running = self.running.lock().unwrap();
        let running = running
            .as_mut()
            .ok_or_else(|| PyRuntimeError::new_err("server is closed"))?;
        if running.listeners.is_empty() {
            return Err(PyRuntimeError::new_err("server already started"));
        }
        self.shared.freeze_methods();
        for listener in running.listeners.drain(..) {
            running.runtime.spawn(accept_loop(
                listener,
                self.shared.clone(),
                running.shutdown.subscribe(),
                running.tls.clone(),
            ));
        }
        Ok(())
    }

    /// Wait for calls and cancellations.
    ///
    /// The GIL is released while waiting. Returns up to ``max_events`` events
    /// as ``(kind, call_id, method_id, payload, client_key)`` tuples, where
    /// kind is 0 for a call and 1 for a cancelled stream, and client_key is
    /// the client's id bytes or its peer string. Without ``timeout_ms`` it
    /// waits until an event arrives; otherwise it returns an empty list on
    /// timeout. Returns None once the server is closed and every event before
    /// the close has been returned.
    #[pyo3(signature = (max_events, timeout_ms=None))]
    fn recv_batch<'py>(
        &self,
        py: Python<'py>,
        max_events: usize,
        timeout_ms: Option<u64>,
    ) -> PyResult<Option<Bound<'py, PyList>>> {
        self.recv(py, max_events, timeout_ms, event_tuple)
    }

    /// A file descriptor that turns readable when events are queued.
    fn _wake_fd(&self) -> PyResult<i32> {
        self.shared
            .wake_fd()
            .map_err(|err| PyOSError::new_err(err.to_string()))
    }

    /// Takes the queued events without waiting. None once closed.
    fn _poll_batch_details<'py>(
        &self,
        py: Python<'py>,
        max_events: usize,
    ) -> PyResult<Option<Bound<'py, PyList>>> {
        if max_events == 0 {
            return Err(PyValueError::new_err("max_events must be greater than 0"));
        }
        self.shared.rearm();
        let mut batch = Vec::new();
        let mut closed = self.shared.is_closed() && self.events.is_empty();
        while !closed && batch.len() < max_events {
            match self.events.try_recv() {
                Ok(Event::Closed) | Err(TryRecvError::Disconnected) => closed = true,
                Ok(event) => batch.push(event),
                Err(TryRecvError::Empty) => break,
            }
        }
        if closed && batch.is_empty() {
            return Ok(None);
        }
        Ok(Some(self.convert_all(py, batch, event_details_tuple)))
    }

    /// Like ``recv_batch``, with a sixth item on every event:
    /// ``(metadata, peer, time_remaining)`` for a call made on a server
    /// created with ``call_details=True``, and None otherwise. metadata is a
    /// tuple of ``(key, value)`` pairs in the order received, without the
    /// transport headers, where value is bytes for ``-bin`` keys and str
    /// otherwise. time_remaining is the seconds left before the deadline, or
    /// None without one. A call from a client with a certificate has a fourth
    /// item, a ``PeerAuth``.
    #[pyo3(signature = (max_events, timeout_ms=None))]
    fn recv_batch_details<'py>(
        &self,
        py: Python<'py>,
        max_events: usize,
        timeout_ms: Option<u64>,
    ) -> PyResult<Option<Bound<'py, PyList>>> {
        self.recv(py, max_events, timeout_ms, event_details_tuple)
    }

    /// Send the serialized response of a unary call, with optional response
    /// metadata as ``(key, value)`` pairs (bytes values for ``-bin`` keys).
    ///
    /// Returns False if the call no longer exists (client cancelled).
    #[pyo3(signature = (call_id, payload, initial_metadata=None, trailing_metadata=None))]
    fn respond(
        &self,
        call_id: u64,
        payload: &Bound<'_, PyAny>,
        initial_metadata: Option<&Bound<'_, PyAny>>,
        trailing_metadata: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<bool> {
        let payload = payload
            .extract::<PyBackedBytes>()
            .map_err(|err| self.reject(call_id, err.into(), "Invalid response"))?;
        let answer = Answer {
            payload: Bytes::from_owner(payload),
            initial_metadata: optional_metadata(initial_metadata)
                .map_err(|err| self.reject_metadata(call_id, err))?,
            trailing_metadata: optional_metadata(trailing_metadata)
                .map_err(|err| self.reject_metadata(call_id, err))?
                .map(MetadataMap::into_headers),
        };
        Ok(self.shared.respond(call_id, Ok(answer)))
    }

    /// End a unary or streaming call with a non-OK status. Messages a stream
    /// already queued are still sent first. Never blocks.
    ///
    /// Returns False if the call no longer exists.
    ///
    /// Raises:
    ///     ValueError: If ``code`` is 0 (OK). The call still ends, with
    ///         ``INTERNAL``, as it does for any argument that can't be used.
    #[pyo3(signature = (call_id, code, message, trailing_metadata=None))]
    fn fail(
        &self,
        call_id: u64,
        code: &Bound<'_, PyAny>,
        message: &Bound<'_, PyAny>,
        trailing_metadata: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<bool> {
        let status = |err| self.reject(call_id, err, "Invalid response status");
        let code: i32 = code.extract().map_err(status)?;
        if code == 0 {
            return Err(status(PyValueError::new_err(
                "fail() needs a non-OK status; use respond() or stream_end()",
            )));
        }
        let message: String = message.extract().map_err(status)?;
        let mut items: Vec<(String, Bound<'_, PyAny>)> = trailing_metadata
            .map(|items| items.extract())
            .transpose()
            .map_err(|err| self.reject_metadata(call_id, err))?
            .unwrap_or_default();
        // grpcio's abort_with_status() sends the rich status this way.
        let details = match items.iter().position(|(key, _)| key == STATUS_DETAILS_KEY) {
            Some(i) => {
                let value: Vec<u8> = items
                    .remove(i)
                    .1
                    .extract()
                    .map_err(|err| self.reject_metadata(call_id, err))?;
                Bytes::from(value)
            }
            None => Bytes::new(),
        };
        let metadata = metadata_map(items).map_err(|err| self.reject_metadata(call_id, err))?;
        let status =
            Status::with_details_and_metadata(Code::from_i32(code), message, details, metadata);
        Ok(self.end_call(call_id, status))
    }

    /// Send one message of a server-streaming call.
    ///
    /// Blocks, with the GIL released, while the client is not reading (HTTP/2
    /// flow control). Returns False once the client is gone.
    fn stream_send(&self, py: Python<'_>, call_id: u64, payload: PyBackedBytes) -> bool {
        let Some(sender) = self.shared.message_sender(call_id) else {
            return false;
        };
        let payload = Bytes::from_owner(payload);
        py.detach(|| sender.blocking_send(&self.handle, payload))
    }

    /// ``stream_send`` without blocking, for callers on an event loop.
    ///
    /// Returns STREAM_SENT, STREAM_FULL if the client hasn't read enough yet
    /// (the message is not queued), or STREAM_CLOSED once the client is gone.
    fn stream_try_send(&self, call_id: u64, payload: PyBackedBytes) -> u8 {
        let Some(sender) = self.shared.message_sender(call_id) else {
            return STREAM_CLOSED;
        };
        match sender.try_send(Bytes::from_owner(payload)) {
            Ok(()) => STREAM_SENT,
            Err(TrySendError::Full(_)) => STREAM_FULL,
            Err(TrySendError::Closed(_)) => STREAM_CLOSED,
        }
    }

    /// Internal to ``aio.server()``: ``stream_try_send`` that holds a message
    /// that doesn't fit, then sends _EVENT_WRITABLE (call id, sent).
    #[pyo3(name = "_stream_send_or_park")]
    fn stream_send_or_park(&self, call_id: u64, payload: PyBackedBytes) -> u8 {
        let Some(sender) = self.shared.message_sender(call_id) else {
            return STREAM_CLOSED;
        };
        match sender.try_send(Bytes::from_owner(payload)) {
            Ok(()) => STREAM_SENT,
            Err(TrySendError::Full(payload)) => {
                let shared = self.shared.clone();
                self.handle.spawn(async move {
                    let sent = sender.send(payload).await;
                    shared.writable(call_id, sent);
                });
                STREAM_PARKED
            }
            Err(TrySendError::Closed(_)) => STREAM_CLOSED,
        }
    }

    /// Send a stream's response headers now, with this metadata. Only for a
    /// server created with ``delay_stream_headers=True``.
    ///
    /// Returns False if the headers already went out or the call is gone.
    fn stream_send_initial_metadata(
        &self,
        call_id: u64,
        metadata: &Bound<'_, PyAny>,
    ) -> PyResult<bool> {
        let metadata = metadata
            .extract()
            .and_then(metadata_map)
            .map_err(|err| self.reject_metadata(call_id, err))?;
        Ok(self.shared.send_initial_metadata(call_id, metadata))
    }

    /// Finish a server-streaming call with an OK status.
    #[pyo3(signature = (call_id, trailing_metadata=None))]
    fn stream_end(
        &self,
        call_id: u64,
        trailing_metadata: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<()> {
        let status = optional_metadata(trailing_metadata)
            .map_err(|err| self.reject_metadata(call_id, err))?
            .map(|md| Status::with_metadata(Code::Ok, "", md));
        self.shared.end_stream(call_id, status);
        Ok(())
    }

    /// Whether a server-streaming call is still open.
    fn stream_open(&self, call_id: u64) -> bool {
        self.shared.stream_sender(call_id).is_some()
    }

    /// Call counts, latencies and message sizes since the server was created,
    /// or None when it was created without ``metrics``.
    ///
    /// Returns ``{"start_time_unix_nano": int, "bounds": [float],
    /// "size_bounds": [int], "methods": {path: {"started": int, "status":
    /// {code: {"count": int, "sum": float, "min": float, "max": float,
    /// "buckets": [int], "sent": {"sum": int, "buckets": [int]},
    /// "rcvd": {"sum": int, "buckets": [int]}}}}}}``. Times are in seconds.
    /// ``bounds`` and ``size_bounds`` are the upper bounds of the buckets,
    /// with one more bucket for anything above the last. ``sent`` and
    /// ``rcvd`` count each call's message bytes, without the gRPC frame
    /// headers; a compressed request counts at its compressed size. Paths that aren't
    /// registered are counted under ``"other"``, and calls forwarded to the
    /// fallback aren't counted. The totals of different methods are read one
    /// after another, not at a single instant.
    fn metrics<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyDict>>> {
        if !self.shared.metrics_enabled() {
            return Ok(None);
        }
        let shared = &self.shared;
        let snapshot = py.detach(|| shared.metrics().map(|metrics| metrics.snapshot()));
        let result = PyDict::new(py);
        result.set_item("start_time_unix_nano", shared.metrics_since())?;
        result.set_item("bounds", PyList::new(py, metrics::BOUNDS)?)?;
        result.set_item("size_bounds", PyList::new(py, metrics::SIZE_BOUNDS)?)?;
        let methods = PyDict::new(py);
        for method in snapshot.unwrap_or_default() {
            let statuses = PyDict::new(py);
            for status in method.statuses {
                let entry = PyDict::new(py);
                entry.set_item("count", status.count)?;
                entry.set_item("sum", status.sum)?;
                entry.set_item("min", status.min)?;
                entry.set_item("max", status.max)?;
                entry.set_item("buckets", PyList::new(py, status.buckets)?)?;
                for (key, sizes) in [("sent", status.sent), ("rcvd", status.rcvd)] {
                    let item = PyDict::new(py);
                    item.set_item("sum", sizes.sum)?;
                    item.set_item("buckets", PyList::new(py, sizes.buckets)?)?;
                    entry.set_item(key, item)?;
                }
                statuses.set_item(status.code, entry)?;
            }
            let entry = PyDict::new(py);
            entry.set_item("started", method.started)?;
            entry.set_item("status", statuses)?;
            methods.set_item(method.name.unwrap_or("other"), entry)?;
        }
        result.set_item("methods", methods)?;
        Ok(Some(result))
    }

    /// Like the start of grpcio's stop(grace): stop listening and send GOAWAY,
    /// so clients send new calls elsewhere. Calls in flight keep running.
    #[pyo3(name = "_drain")]
    fn drain(&self) {
        self.shared.drain();
    }

    /// Stop the server without waiting for calls in flight. Safe to call twice.
    ///
    /// Clients of calls still running get UNAVAILABLE, and ``recv_batch``
    /// returns None.
    fn close(&self, py: Python<'_>) {
        let running = self.running.lock().unwrap().take();
        self.shared.close();
        if let Some(running) = running {
            let _ = running.shutdown.send(true);
            let shared = self.shared.clone();
            py.detach(move || {
                // Let connections send GOAWAY before the runtime goes away.
                running.runtime.block_on(
                    shared.wait_connections_closed(CALL_DRAIN_TIMEOUT + CONNECTION_DRAIN_TIMEOUT),
                );
                running.runtime.shutdown_timeout(RUNTIME_SHUTDOWN_TIMEOUT);
            });
            self.remove_socket_file();
        }
    }
}

impl NativeGrpcFront {
    fn remove_socket_file(&self) {
        if let Some(path) = &self.socket_path {
            let _ = std::fs::remove_file(path);
        }
    }

    fn end_call(&self, call_id: u64, status: Status) -> bool {
        if self.shared.is_unary(call_id) {
            return self.shared.respond(call_id, Err(status));
        }
        self.shared.end_stream(call_id, Some(status))
    }

    /// Ends the call as grpcio does when it can't send the metadata, so the
    /// client isn't left waiting, and hands the error back to the caller.
    fn reject_metadata(&self, call_id: u64, err: PyErr) -> PyErr {
        self.reject(call_id, err, "Invalid metadata")
    }

    fn reject(&self, call_id: u64, err: PyErr, message: &str) -> PyErr {
        self.end_call(call_id, Status::internal(message));
        err
    }
}

impl Drop for NativeGrpcFront {
    fn drop(&mut self) {
        self.shared.close();
        if let Some(running) = self.running.lock().unwrap().take() {
            let _ = running.shutdown.send(true);
            running.runtime.shutdown_background();
            self.remove_socket_file();
        }
    }
}

impl NativeGrpcFront {
    fn recv<'py>(
        &self,
        py: Python<'py>,
        max_events: usize,
        timeout_ms: Option<u64>,
        convert: Convert<'py>,
    ) -> PyResult<Option<Bound<'py, PyList>>> {
        if max_events == 0 {
            return Err(PyValueError::new_err("max_events must be greater than 0"));
        }
        let (batch, closed) = py.detach(|| {
            let mut batch = Vec::new();
            // The close event may have been taken with the previous batch.
            if self.shared.is_closed() && self.events.is_empty() {
                return (batch, true);
            }
            let first = match timeout_ms {
                Some(ms) => self.events.recv_timeout(Duration::from_millis(ms)),
                None => self
                    .events
                    .recv()
                    .map_err(|_| RecvTimeoutError::Disconnected),
            };
            match first {
                Ok(Event::Closed) | Err(RecvTimeoutError::Disconnected) => return (batch, true),
                Ok(event) => batch.push(event),
                Err(RecvTimeoutError::Timeout) => return (batch, false),
            }
            while batch.len() < max_events {
                match self.events.try_recv() {
                    Ok(Event::Closed) => return (batch, true),
                    Ok(event) => batch.push(event),
                    Err(_) => break,
                }
            }
            (batch, false)
        });
        if closed && batch.is_empty() {
            return Ok(None);
        }
        Ok(Some(self.convert_all(py, batch, convert)))
    }

    /// Converts a batch of events. One that can't be converted, say because
    /// its request is too big to copy, ends its own call instead of losing
    /// the batch.
    fn convert_all<'py>(
        &self,
        py: Python<'py>,
        batch: Vec<Event>,
        convert: Convert<'py>,
    ) -> Bound<'py, PyList> {
        enum Waiting {
            Call(u64),
            Resolve(u64),
            Nothing,
        }
        let items = PyList::empty(py);
        let mut spent = Vec::new();
        for event in batch {
            let waiting = match &event {
                Event::Call { call_id, .. } => Waiting::Call(*call_id),
                Event::Resolve { resolve_id, .. } => Waiting::Resolve(*resolve_id),
                _ => Waiting::Nothing,
            };
            let added = convert(py, event, &mut spent).and_then(|item| items.append(item));
            if let Err(err) = added {
                log::warn!("gRPC server could not hand an event to Python: {err}");
                match waiting {
                    Waiting::Call(call_id) => {
                        let status = if err.is_instance_of::<PyMemoryError>(py) {
                            Status::resource_exhausted("Not enough memory for the request")
                        } else {
                            Status::internal("Could not hand the request to the server")
                        };
                        self.end_call(call_id, status);
                    }
                    // Forwarded, as when the lookup fails, and asked again next time.
                    Waiting::Resolve(resolve_id) => {
                        let _ = self.shared.resolved(resolve_id, None, false);
                    }
                    Waiting::Nothing => {}
                }
            }
        }
        self.release(py, spent);
        items
    }

    /// Frees request frames without the GIL: they come from the io threads'
    /// malloc arenas, so freeing them can wait on those arenas' locks.
    fn release(&self, py: Python<'_>, spent: Vec<Payload>) {
        if !spent.is_empty() {
            py.detach(move || drop(spent));
        }
    }
}

type Convert<'py> = fn(Python<'py>, Event, &mut Vec<Payload>) -> PyResult<Bound<'py, PyTuple>>;

const STATUS_DETAILS_KEY: &str = "grpc-status-details-bin";

fn optional_metadata(items: Option<&Bound<'_, PyAny>>) -> PyResult<Option<MetadataMap>> {
    items
        .map(|items| items.extract().and_then(metadata_map))
        .transpose()
}

fn metadata_map(items: Vec<(String, Bound<'_, PyAny>)>) -> PyResult<MetadataMap> {
    let mut metadata = MetadataMap::with_capacity(items.len());
    for (key, value) in items {
        if key.starts_with("grpc-") || key.starts_with(':') {
            return Err(PyValueError::new_err(format!(
                "metadata key {key:?} is reserved"
            )));
        }
        let invalid = || PyValueError::new_err(format!("invalid metadata {key:?}"));
        // Keys arrive lowercased on the wire, so grpcio rejects uppercase ones.
        if key.bytes().any(|b| b.is_ascii_uppercase()) {
            return Err(invalid());
        }
        if key.ends_with("-bin") {
            let key = BinaryMetadataKey::from_bytes(key.as_bytes()).map_err(|_| invalid())?;
            let value: &[u8] = value.extract().map_err(|_| invalid())?;
            metadata.append_bin(key, BinaryMetadataValue::from_bytes(value));
        } else {
            let key = AsciiMetadataKey::from_bytes(key.as_bytes()).map_err(|_| invalid())?;
            let value = match value.extract::<&str>() {
                Ok(text) => AsciiMetadataValue::try_from(text).map_err(|_| invalid())?,
                // grpcio also takes ASCII bytes here and sends them as text.
                Err(_) => {
                    let raw: &[u8] = value.extract().map_err(|_| invalid())?;
                    if !raw.is_ascii() {
                        return Err(invalid());
                    }
                    AsciiMetadataValue::try_from(raw).map_err(|_| invalid())?
                }
            };
            metadata.append(key, value);
        }
    }
    Ok(metadata)
}

// Requests in at least this many frames are freed after the GIL is released.
const RELEASE_FRAMES: usize = 16;

fn event_tuple<'py>(
    py: Python<'py>,
    event: Event,
    spent: &mut Vec<Payload>,
) -> PyResult<Bound<'py, PyTuple>> {
    match event {
        Event::Call {
            call_id,
            method_id,
            payload,
            client_key,
            ..
        } => {
            let key: Bound<'py, PyAny> = match client_key {
                ClientKey::Id(id) => PyBytes::new(py, &id).into_any(),
                ClientKey::Peer(peer) => peer.address.as_ref().into_pyobject(py)?.into_any(),
            };
            let bytes = payload_bytes(py, &payload)?;
            if matches!(&payload, Payload::Frames(frames, _) if frames.len() >= RELEASE_FRAMES) {
                spent.push(payload);
            }
            (EVENT_CALL, call_id, method_id, bytes, key).into_pyobject(py)
        }
        Event::Cancel { call_id } => {
            (EVENT_CANCEL, call_id, 0u32, py.None(), py.None()).into_pyobject(py)
        }
        Event::Resolve {
            resolve_id, path, ..
        } => (EVENT_RESOLVE, resolve_id, 0u32, path, py.None()).into_pyobject(py),
        Event::Refused {
            call_id, method_id, ..
        } => (EVENT_REFUSED, call_id, method_id, py.None(), py.None()).into_pyobject(py),
        Event::Writable { call_id, sent } => {
            (EVENT_WRITABLE, call_id, 0u32, sent, py.None()).into_pyobject(py)
        }
        Event::Closed => Err(PyRuntimeError::new_err("unexpected close event")),
    }
}

fn payload_bytes<'py>(py: Python<'py>, payload: &Payload) -> PyResult<Bound<'py, PyBytes>> {
    let (frames, len) = match payload {
        Payload::One(bytes) => return Ok(PyBytes::new(py, bytes)),
        Payload::Frames(frames, len) => (frames, *len),
    };
    debug_assert_eq!(frames.iter().map(Bytes::len).sum::<usize>(), len);
    // PyBytes::new_with zeroes the buffer first, which costs throughput
    // while the GIL is held. SAFETY: the bytes object is new and unshared,
    // and the frames fill exactly its `len` bytes.
    unsafe {
        let ptr =
            pyo3::ffi::PyBytes_FromStringAndSize(std::ptr::null(), len as pyo3::ffi::Py_ssize_t);
        let bytes = Bound::from_owned_ptr_or_err(py, ptr)?.cast_into_unchecked::<PyBytes>();
        let mut at = pyo3::ffi::PyBytes_AsString(ptr) as *mut u8;
        for frame in frames {
            std::ptr::copy_nonoverlapping(frame.as_ptr(), at, frame.len());
            at = at.add(frame.len());
        }
        Ok(bytes)
    }
}

fn event_details_tuple<'py>(
    py: Python<'py>,
    event: Event,
    spent: &mut Vec<Payload>,
) -> PyResult<Bound<'py, PyTuple>> {
    let details = match &event {
        Event::Call {
            details: Some(details),
            ..
        }
        | Event::Resolve {
            details: Some(details),
            ..
        }
        | Event::Refused {
            details: Some(details),
            ..
        } => details_tuple(py, details)?.into_any(),
        _ => py.None().into_bound(py),
    };
    let base = event_tuple(py, event, spent)?;
    let mut items: Vec<Bound<'py, PyAny>> = base.iter().collect();
    items.push(details);
    PyTuple::new(py, items)
}

fn details_tuple<'py>(py: Python<'py>, details: &CallDetails) -> PyResult<Bound<'py, PyTuple>> {
    let mut metadata = Vec::with_capacity(details.metadata.len());
    for (key, value) in &details.metadata {
        let value: Bound<'py, PyAny> = match value {
            MetadataValue::Ascii(text) => {
                String::from_utf8_lossy(text).into_pyobject(py)?.into_any()
            }
            MetadataValue::Binary(bytes) => PyBytes::new(py, bytes).into_any(),
        };
        metadata.push((key.as_str(), value).into_pyobject(py)?);
    }
    let remaining = details.deadline.map(|deadline| {
        deadline
            .saturating_duration_since(tokio::time::Instant::now())
            .as_secs_f64()
    });
    let metadata = PyTuple::new(py, metadata)?;
    let peer = details.peer.address.as_ref();
    match &details.peer.auth {
        None => (metadata, peer, remaining).into_pyobject(py),
        Some(auth) => {
            let auth = Bound::new(py, PeerAuth(auth.clone()))?;
            (metadata, peer, remaining, auth).into_pyobject(py)
        }
    }
}

enum StdListener {
    Tcp(std::net::TcpListener),
    Unix(std::os::unix::net::UnixListener),
}

impl StdListener {
    /// Needs a tokio runtime context.
    fn into_tokio(self) -> std::io::Result<Listener> {
        match self {
            StdListener::Tcp(listener) => {
                Ok(Listener::Tcp(tokio::net::TcpListener::from_std(listener)?))
            }
            StdListener::Unix(listener) => Ok(Listener::Unix(tokio::net::UnixListener::from_std(
                listener,
            )?)),
        }
    }
}

struct BoundSockets {
    listeners: Vec<StdListener>,
    port: u16,
    socket_path: Option<PathBuf>,
}

fn bind(target: &str, reuse_port: bool) -> std::io::Result<BoundSockets> {
    let unix_path = target
        .strip_prefix("unix://")
        .or_else(|| target.strip_prefix("unix:"));
    if let Some(path) = unix_path {
        let path = PathBuf::from(path);
        // Like grpc-core: a socket file left by a server that is gone would
        // otherwise make every restart fail.
        if std::fs::symlink_metadata(&path).is_ok_and(|meta| meta.file_type().is_socket()) {
            std::fs::remove_file(&path)?;
        }
        let listener = std::os::unix::net::UnixListener::bind(&path)?;
        listener.set_nonblocking(true)?;
        return Ok(BoundSockets {
            listeners: vec![StdListener::Unix(listener)],
            port: 1,
            socket_path: Some(path),
        });
    }
    // Like grpc-core, bind every address the host resolves to (localhost is
    // both 127.0.0.1 and ::1), all on the port the first one got. Without
    // reuse_port, a port already in use fails.
    let mut addrs: Vec<std::net::SocketAddr> = Vec::new();
    for addr in target.to_socket_addrs()? {
        if !addrs.contains(&addr) {
            addrs.push(addr);
        }
    }
    let mut listeners = Vec::new();
    let mut port = 0;
    let mut first_error = None;
    for mut addr in addrs {
        if port != 0 {
            addr.set_port(port);
        }
        match bind_tcp(addr, reuse_port) {
            Ok(listener) => {
                listener.set_nonblocking(true)?;
                port = listener.local_addr()?.port();
                listeners.push(StdListener::Tcp(listener));
            }
            Err(err) => {
                log::warn!("gRPC server could not bind {addr}: {err}");
                first_error.get_or_insert(err);
            }
        }
    }
    if listeners.is_empty() {
        return Err(
            first_error.unwrap_or_else(|| std::io::Error::other("host resolved to no address"))
        );
    }
    Ok(BoundSockets {
        listeners,
        port,
        socket_path: None,
    })
}

// std listens with 128, which drops SYNs when many clients connect at once.
// The kernel caps this at net.core.somaxconn, as with grpc-core's SOMAXCONN.
const LISTEN_BACKLOG: i32 = 4096;

fn bind_tcp(
    addr: std::net::SocketAddr,
    reuse_port: bool,
) -> std::io::Result<std::net::TcpListener> {
    // std can't set the backlog or SO_REUSEPORT, so bind with socket2.
    let socket = socket2::Socket::new(
        socket2::Domain::for_address(addr),
        socket2::Type::STREAM,
        Some(socket2::Protocol::TCP),
    )?;
    // std sets SO_REUSEADDR on Unix too.
    socket.set_reuse_address(true)?;
    if reuse_port {
        socket.set_reuse_port(true)?;
    }
    socket.bind(&addr.into())?;
    socket.listen(LISTEN_BACKLOG)?;
    Ok(socket.into())
}

#[pymodule]
fn _native(m: &Bound<'_, PyModule>) -> PyResult<()> {
    let _ = pyo3_log::try_init();
    m.add_class::<NativeGrpcFront>()?;
    m.add_class::<PeerAuth>()?;
    m.add("EVENT_CALL", EVENT_CALL)?;
    m.add("EVENT_CANCEL", EVENT_CANCEL)?;
    m.add("_EVENT_RESOLVE", EVENT_RESOLVE)?;
    m.add("_MAX_RESOLVED", MAX_RESOLVED)?;
    m.add("_EVENT_WRITABLE", EVENT_WRITABLE)?;
    m.add("_EVENT_REFUSED", EVENT_REFUSED)?;
    m.add("_STREAM_PARKED", STREAM_PARKED)?;
    m.add("STREAM_SENT", STREAM_SENT)?;
    m.add("STREAM_FULL", STREAM_FULL)?;
    m.add("STREAM_CLOSED", STREAM_CLOSED)?;
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;
    Ok(())
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn listener_queues_more_than_std_backlog() {
        // Nothing accepts, so connects past the backlog would time out.
        for reuse_port in [false, true] {
            let listener = bind_tcp("127.0.0.1:0".parse().unwrap(), reuse_port).unwrap();
            let addr = listener.local_addr().unwrap();
            let _clients: Vec<_> = (0..200)
                .map(|_| {
                    std::net::TcpStream::connect_timeout(&addr, Duration::from_millis(500)).unwrap()
                })
                .collect();
        }
    }
}
