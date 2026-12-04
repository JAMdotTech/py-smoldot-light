//! Bounded Python ownership around the pinned JAM light engine.
//!
//! The worker owns all engine handles and moves only JSON text across the
//! Python/native boundary.

use async_channel::{Receiver as AsyncReceiver, Sender as AsyncSender};
use crossbeam_channel::{bounded, Sender};
use futures_lite::{future, StreamExt};
use futures_util::{future::BoxFuture, stream::FuturesUnordered, FutureExt};
use parking_lot::Mutex;
use pyo3::{exceptions, prelude::*};
use serde_json::Value;
use smoldot_jam_light::{
    platform::{DefaultPlatform, PlatformRef},
    AddChainConfig, AddChainConfigJsonRpc, ChainId, Client, HandleRpcError, JsonRpcResponses,
};
use std::{
    collections::HashMap,
    num::NonZeroU32,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    thread::{self, JoinHandle},
    time::Duration,
};

type Reply<T> = Sender<Result<T, String>>;
type Responses = JsonRpcResponses<Arc<DefaultPlatform>>;
type Response = (u64, Option<String>, Responses);
const DEFAULT_MAX_MESSAGE_SIZE: usize = 48 * 1024 * 1024;
// Matches the pinned JAM JSON-RPC frontend's input limit.
const MAX_RPC_REQUEST_BYTES: usize = 64 * 1024;
const CANCEL_PREFIX: &str = r#"{"jsonrpc":"2.0","method":"jam_cancel","params":["#;
const CANCEL_SUFFIX: &str = "]}";
const CANCEL_RETRY_INTERVAL: Duration = Duration::from_millis(5);

enum Command {
    Add {
        spec: String,
        allow_provisional: bool,
        reply: Reply<u64>,
    },
    Request {
        chain: u64,
        request: String,
        id: Value,
    },
    Remove {
        chain: u64,
        reply: Reply<()>,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RequestState {
    Queued,
    Sent,
    CancelBeforeSend,
    CancelPending,
    CancelSent,
}

struct Shared {
    closed: AtomicBool,
    fatal: Mutex<Option<String>>,
    chains: Mutex<HashMap<u64, bool>>,
    // A canceled ID remains reserved until the engine acknowledges its end.
    // This prevents a late response from releasing a newer same-ID request.
    pending: Mutex<HashMap<(u64, String), RequestState>>,
    max_pending: usize,
    max_size: usize,
}

impl Shared {
    fn ensure_open(&self) -> PyResult<()> {
        if self.closed.load(Ordering::Acquire) {
            return Err(exceptions::PyRuntimeError::new_err(
                self.fatal
                    .lock()
                    .clone()
                    .unwrap_or_else(|| "JAM client is closed".into()),
            ));
        }
        Ok(())
    }

    fn release_chain(&self, chain: u64) {
        self.chains.lock().remove(&chain);
        self.pending.lock().retain(|(owner, _), _| *owner != chain);
    }

    fn cancel(&self, chain: u64, id: &Value) -> bool {
        let mut pending = self.pending.lock();
        let Some(state) = pending.get_mut(&(chain, id.to_string())) else {
            return false;
        };
        match state {
            RequestState::Queued => *state = RequestState::CancelBeforeSend,
            RequestState::Sent => *state = RequestState::CancelPending,
            _ => return false,
        }
        true
    }

    /// Retry within the original request's reservation until the native queue
    /// accepts the notification. A terminal response removes that reservation.
    fn forward_cancellations(
        &self,
        mut enqueue: impl FnMut(u64, String) -> Result<(), HandleRpcError>,
    ) -> Result<bool, HandleRpcError> {
        let mut retry = false;
        for ((chain, id), state) in self.pending.lock().iter_mut() {
            if *state != RequestState::CancelPending {
                continue;
            }
            let message = format!("{CANCEL_PREFIX}{id}{CANCEL_SUFFIX}");
            match enqueue(*chain, message) {
                Ok(()) => *state = RequestState::CancelSent,
                Err(HandleRpcError::TooManyPendingRequests { .. }) => retry = true,
                Err(error) => return Err(error),
            }
        }
        Ok(retry)
    }
}

/// A peer-connected JAM light client with explicit bounded ownership.
///
/// Each instance owns one active chain, so response IDs are unambiguous.
/// ``response_callback`` runs on the native owner thread. It should only wake
/// an event loop or enqueue into a bounded queue, never block awaiting Python
/// work on the caller's thread. No duplicate response queue is retained here.
#[pyclass(module = "smoldot_jam")]
pub struct JamSmoldotClient {
    commands: AsyncSender<Command>,
    cancel_wakeup: AsyncSender<()>,
    shutdown: AsyncSender<()>,
    thread: Mutex<Option<JoinHandle<()>>>,
    shared: Arc<Shared>,
}

#[pymethods]
impl JamSmoldotClient {
    /// The Graypaper version this binding's native engine verifies.
    #[classattr]
    const PROTOCOL_VERSION: &'static str = smoldot_jam_core::jam::PROTOCOL_VERSION;

    #[new]
    #[pyo3(signature = (response_callback, max_pending_requests=64, queue_size=256, max_size=DEFAULT_MAX_MESSAGE_SIZE))]
    fn new(
        py: Python<'_>,
        response_callback: Py<PyAny>,
        max_pending_requests: usize,
        queue_size: usize,
        max_size: usize,
    ) -> PyResult<Self> {
        if !response_callback.bind(py).is_callable() {
            return Err(exceptions::PyTypeError::new_err(
                "response_callback must be callable",
            ));
        }
        if max_pending_requests == 0
            || max_pending_requests > u32::MAX as usize
            || queue_size == 0
            || queue_size > u32::MAX as usize
            || max_size == 0
        {
            return Err(exceptions::PyValueError::new_err(
                "native limits must be positive bounded integers",
            ));
        }
        let (commands, command_rx) = async_channel::bounded(max_pending_requests);
        let (cancel_wakeup, cancel_rx) = async_channel::bounded(1);
        let (shutdown, shutdown_rx) = async_channel::bounded(1);
        let shared = Arc::new(Shared {
            closed: AtomicBool::new(false),
            fatal: Mutex::new(None),
            chains: Mutex::new(HashMap::new()),
            pending: Mutex::new(HashMap::new()),
            max_pending: max_pending_requests,
            max_size,
        });
        let owner = shared.clone();
        let worker = thread::Builder::new()
            .name("smoldot-jam-owner".into())
            .spawn(move || {
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    future::block_on(run(
                        command_rx,
                        cancel_rx,
                        shutdown_rx,
                        &owner,
                        &response_callback,
                        queue_size,
                    ))
                }));
                if result.is_err() {
                    *owner.fatal.lock() = Some("JAM native owner panicked".into());
                }
                let fatal_reason = owner.fatal.lock().clone();
                if let Some(reason) = fatal_reason {
                    let message = serde_json::json!({"jsonrpc":"2.0", "method":"jam_clientStopped",
                    "params":{"reason":reason}})
                    .to_string();
                    let _ = invoke(&response_callback, &message);
                }
                owner.pending.lock().clear();
                owner.chains.lock().clear();
                owner.closed.store(true, Ordering::Release);
            })
            .map_err(|error| exceptions::PyRuntimeError::new_err(error.to_string()))?;
        Ok(Self {
            commands,
            cancel_wakeup,
            shutdown,
            thread: Mutex::new(Some(worker)),
            shared,
        })
    }

    /// Add a caller-trusted JAM specification, pinned to its canonical genesis.
    #[pyo3(signature = (spec_json, genesis_hash, allow_provisional=false))]
    fn add_chain(
        &self,
        py: Python<'_>,
        spec_json: String,
        genesis_hash: Vec<u8>,
        allow_provisional: bool,
    ) -> PyResult<u64> {
        self.shared.ensure_open()?;
        validate_spec(&spec_json, &genesis_hash, self.shared.max_size)
            .map_err(exceptions::PyValueError::new_err)?;
        // This policy is binding-owned: a caller cannot re-enable the unsafe
        // authority-only warp path through an otherwise trusted specification.
        let mut spec: Value = serde_json::from_str(&spec_json)
            .map_err(|_| exceptions::PyValueError::new_err("invalid JSON specification"))?;
        spec["jamsdk_disable_warp"] = Value::Bool(true);
        let (tx, rx) = bounded(1);
        self.commands
            .try_send(Command::Add {
                spec: spec.to_string(),
                allow_provisional,
                reply: tx,
            })
            .map_err(|_| {
                exceptions::PyBufferError::new_err("JAM command queue is full or closed")
            })?;
        py.detach(move || rx.recv_timeout(Duration::from_secs(30)))
            .map_err(|_| {
                exceptions::PyRuntimeError::new_err("JAM owner stopped or add-chain timed out")
            })?
            .map_err(exceptions::PyRuntimeError::new_err)
    }

    /// Queue one request without blocking the Python event loop.
    fn json_rpc_request(&self, chain_id: u64, request_json: String) -> PyResult<()> {
        self.shared.ensure_open()?;
        if request_json.len() > self.shared.max_size {
            return Err(exceptions::PyValueError::new_err(
                "request exceeds native message limit",
            ));
        }
        let request: Value = serde_json::from_str(&request_json)
            .map_err(|_| exceptions::PyValueError::new_err("invalid JSON request"))?;
        let id = request_id(&request).map_err(exceptions::PyValueError::new_err)?;
        let provisional = *self
            .shared
            .chains
            .lock()
            .get(&chain_id)
            .ok_or_else(|| exceptions::PyKeyError::new_err("unknown JAM chain ID"))?;
        enforce_read_policy(&request, provisional).map_err(exceptions::PyValueError::new_err)?;
        let key = (chain_id, id.to_string());
        if CANCEL_PREFIX.len() + key.1.len() + CANCEL_SUFFIX.len() > MAX_RPC_REQUEST_BYTES {
            return Err(exceptions::PyValueError::new_err(
                "request ID exceeds the native cancellation message limit",
            ));
        }
        {
            let mut pending = self.shared.pending.lock();
            if pending.len() >= self.shared.max_pending {
                return Err(exceptions::PyBufferError::new_err(
                    "JAM pending request limit reached",
                ));
            }
            if pending.contains_key(&key) {
                return Err(exceptions::PyValueError::new_err(
                    "request ID is already owned by this chain",
                ));
            }
            pending.insert(key.clone(), RequestState::Queued);
        }
        if self
            .commands
            .try_send(Command::Request {
                chain: chain_id,
                request: request_json,
                id,
            })
            .is_err()
        {
            self.shared.pending.lock().remove(&key);
            return Err(exceptions::PyBufferError::new_err(
                "JAM command queue is full or closed",
            ));
        }
        Ok(())
    }

    /// Release local ownership and ask the native read scheduler to cancel.
    /// Late acknowledgments still reach the callback for unsubscribe cleanup.
    fn cancel_request(&self, chain_id: u64, request_id: &Bound<'_, PyAny>) -> PyResult<()> {
        let id = python_id(request_id)?;
        // The channel is a coalesced wakeup. Pending entries own cancellation
        // until it is forwarded or the original response arrives.
        if self.shared.cancel(chain_id, &id)
            && self
                .cancel_wakeup
                .try_send(())
                .is_err_and(|error| error.is_closed())
        {
            return Err(exceptions::PyRuntimeError::new_err("JAM owner is closed"));
        }
        Ok(())
    }

    /// Remove precisely this chain and cancel its requests and subscriptions.
    fn remove_chain(&self, py: Python<'_>, chain_id: u64) -> PyResult<()> {
        self.shared.ensure_open()?;
        if !self.shared.chains.lock().contains_key(&chain_id) {
            return Err(exceptions::PyKeyError::new_err("unknown JAM chain ID"));
        }
        let sender = self.commands.clone();
        let (tx, rx) = bounded(1);
        py.detach(move || {
            sender
                .send_blocking(Command::Remove {
                    chain: chain_id,
                    reply: tx,
                })
                .map_err(|_| "JAM owner is closed".to_string())?;
            rx.recv_timeout(Duration::from_secs(30))
                .map_err(|_| "JAM remove-chain timed out".to_string())?
        })
        .map_err(exceptions::PyRuntimeError::new_err)
    }

    /// Stop every owned chain and join the owner thread, with the GIL released.
    fn close(&self, py: Python<'_>) -> PyResult<()> {
        self.signal_close();
        let handle = self.thread.lock().take();
        if let Some(handle) = handle {
            if handle.thread().id() != thread::current().id() {
                py.detach(move || {
                    let _ = handle.join();
                });
            }
        }
        if let Some(error) = self.shared.fatal.lock().clone() {
            return Err(exceptions::PyRuntimeError::new_err(error));
        }
        Ok(())
    }

    #[getter]
    fn closed(&self) -> bool {
        self.shared.closed.load(Ordering::Acquire)
    }

    #[getter]
    fn error(&self) -> Option<String> {
        self.shared.fatal.lock().clone()
    }

    #[getter]
    fn pending_requests(&self) -> usize {
        self.shared
            .pending
            .lock()
            .values()
            .filter(|state| matches!(state, RequestState::Queued | RequestState::Sent))
            .count()
    }
}

impl JamSmoldotClient {
    fn signal_close(&self) {
        self.shared.closed.store(true, Ordering::Release);
        let _ = self.shutdown.try_send(());
    }
}

impl Drop for JamSmoldotClient {
    fn drop(&mut self) {
        self.signal_close();
        if let Some(handle) = self.thread.get_mut().take() {
            if handle.thread().id() != thread::current().id() {
                // Explicit close is preferred. During interpreter finalization
                // attaching is forbidden; never wait for a GIL-bound callback then.
                let _ = Python::try_attach(|py| {
                    py.detach(move || {
                        let _ = handle.join();
                    })
                });
            }
        }
    }
}

fn validate_spec(spec_json: &str, expected: &[u8], max_size: usize) -> Result<(), String> {
    if expected.len() != 32 {
        return Err("genesis_hash must contain exactly 32 bytes".into());
    }
    if spec_json.len() > max_size {
        return Err("chain specification exceeds native message limit".into());
    }
    let spec =
        smoldot_jam_core::jam::chain_spec::JamChainSpec::from_json_bytes(spec_json.as_bytes())
            .map_err(|error| format!("invalid JAM specification: {error:?}"))?;
    let encoded = spec.genesis_header().encode(spec.params());
    if smoldot_jam_core::jam::codec::header_hash(&encoded) != expected {
        return Err("JAM specification does not match expected genesis hash".into());
    }
    Ok(())
}

fn request_id(request: &Value) -> Result<Value, &'static str> {
    if request.get("jsonrpc").and_then(Value::as_str) != Some("2.0")
        || request.get("method").and_then(Value::as_str).is_none()
    {
        return Err("a JSON-RPC 2.0 request with a method is required");
    }
    let id = request.get("id").ok_or("a request ID is required")?;
    if id.is_string() || id.as_i64().is_some() || id.as_u64().is_some() {
        Ok(id.clone())
    } else {
        Err("request ID must be an integer or string")
    }
}

fn python_id(value: &Bound<'_, PyAny>) -> PyResult<Value> {
    if let Ok(text) = value.extract::<String>() {
        return Ok(Value::String(text));
    }
    if value.is_instance_of::<pyo3::types::PyBool>() {
        return Err(exceptions::PyValueError::new_err(
            "request ID must be an integer or string",
        ));
    }
    if let Ok(number) = value.extract::<u64>() {
        return Ok(Value::from(number));
    }
    if let Ok(number) = value.extract::<i64>() {
        return Ok(Value::from(number));
    }
    Err(exceptions::PyValueError::new_err(
        "request ID must be an integer or string",
    ))
}

fn enforce_read_policy(request: &Value, allow_provisional: bool) -> Result<(), &'static str> {
    if allow_provisional {
        return Ok(());
    }
    let method = request["method"].as_str().unwrap_or("");
    let position = match method {
        "jam_verificationContext" => Some(1),
        "jam_stateValue" => Some(3),
        _ => None,
    };
    if position
        .and_then(|index| request["params"].get(index))
        .and_then(Value::as_bool)
        == Some(true)
    {
        return Err("provisional reads were not enabled when adding this chain");
    }
    Ok(())
}

fn invoke(callback: &Py<PyAny>, message: &str) -> Result<(), String> {
    Python::try_attach(|py| {
        callback
            .call1(py, (message,))
            .map(|_| ())
            .map_err(|_| "JAM response callback failed".into())
    })
    .unwrap_or_else(|| Err("Python interpreter is shutting down".into()))
}

fn response(chain: u64, mut stream: Responses) -> BoxFuture<'static, Response> {
    async move {
        let item = stream.next().await;
        (chain, item, stream)
    }
    .boxed()
}

enum Event {
    Stop,
    WakeCancellation,
    Command(Command),
    Response(Response),
}

async fn run(
    commands: AsyncReceiver<Command>,
    cancel_wakeup: AsyncReceiver<()>,
    shutdown: AsyncReceiver<()>,
    shared: &Arc<Shared>,
    callback: &Py<PyAny>,
    queue_size: usize,
) {
    let platform = DefaultPlatform::new("smoldot-jam".into(), env!("CARGO_PKG_VERSION").into());
    let mut engine: Client<Arc<DefaultPlatform>, ()> = Client::new(platform.clone());
    let mut chains: HashMap<u64, ChainId> = HashMap::new();
    let mut next_chain = 0u64;
    let mut responses = FuturesUnordered::<BoxFuture<'static, Response>>::new();
    loop {
        let retry = match shared.forward_cancellations(|chain, message| match chains.get(&chain) {
            Some(native) => engine.json_rpc_request(message, *native),
            None => Ok(()),
        }) {
            Ok(retry) => retry,
            Err(error) => {
                *shared.fatal.lock() =
                    Some(format!("JAM cancellation could not be queued: {error}"));
                break;
            }
        };
        let event = future::or(
            async {
                let _ = shutdown.recv().await;
                Event::Stop
            },
            future::or(
                future::or(
                    async {
                        cancel_wakeup
                            .recv()
                            .await
                            .map_or(Event::Stop, |()| Event::WakeCancellation)
                    },
                    async {
                        if !retry {
                            future::pending::<()>().await;
                        }
                        platform.sleep(CANCEL_RETRY_INTERVAL).await;
                        Event::WakeCancellation
                    },
                ),
                future::or(
                    async { commands.recv().await.map_or(Event::Stop, Event::Command) },
                    async {
                        if responses.is_empty() {
                            future::pending::<()>().await;
                        }
                        Event::Response(responses.next().await.expect("nonempty response set"))
                    },
                ),
            ),
        )
        .await;
        match event {
            Event::Stop => break,
            Event::WakeCancellation => continue,
            Event::Command(Command::Add {
                spec,
                allow_provisional,
                reply,
            }) => {
                if !chains.is_empty() {
                    let _ = reply.try_send(Err(
                        "one JAM chain per native client; create another client for another chain"
                            .into(),
                    ));
                    continue;
                }
                let config = AddChainConfig {
                    user_data: (),
                    specification: &spec,
                    database_content: "",
                    potential_relay_chains: std::iter::empty(),
                    json_rpc: AddChainConfigJsonRpc::Enabled {
                        max_pending_requests: NonZeroU32::new(shared.max_pending as u32).unwrap(),
                        max_subscriptions: queue_size as u32,
                    },
                    statement_protocol_config: None,
                    max_pending_transactions: NonZeroU32::new(1).unwrap(),
                };
                match engine.add_chain(config) {
                    Ok(success) => {
                        let id = next_chain;
                        next_chain = match next_chain.checked_add(1) {
                            Some(value) => value,
                            None => {
                                let _ = engine.remove_chain(success.chain_id);
                                break;
                            }
                        };
                        chains.insert(id, success.chain_id);
                        shared.chains.lock().insert(id, allow_provisional);
                        responses.push(response(
                            id,
                            success.json_rpc_responses.expect("RPC enabled"),
                        ));
                        if reply.try_send(Ok(id)).is_err() {
                            let _ = engine.remove_chain(chains.remove(&id).unwrap());
                            shared.release_chain(id);
                        }
                    }
                    Err(error) => {
                        let _ = reply.try_send(Err(format!("{error:?}")));
                    }
                }
            }
            Event::Command(Command::Request { chain, request, id }) => {
                let key = (chain, id.to_string());
                let result = {
                    let mut pending = shared.pending.lock();
                    let Some(state) = pending.get_mut(&key) else {
                        continue;
                    };
                    let result = if *state == RequestState::CancelBeforeSend {
                        Err((-32800, "JAM SDK request cancelled".to_string()))
                    } else {
                        chains
                            .get(&chain)
                            .ok_or_else(|| (-32041, "unknown JAM chain ID".to_string()))
                            .and_then(|native| {
                                engine
                                    .json_rpc_request(request, *native)
                                    .map_err(|error| (-32041, error.to_string()))
                            })
                    };
                    match &result {
                        Ok(()) => *state = RequestState::Sent,
                        Err(_) => {
                            pending.remove(&key);
                        }
                    }
                    result
                };
                if let Err((code, message)) = result {
                    let message = serde_json::json!({"jsonrpc":"2.0", "id":id,
                        "error":{"code":code,"message":message}})
                    .to_string();
                    if let Err(error) = invoke(callback, &message) {
                        *shared.fatal.lock() = Some(error);
                        break;
                    }
                }
            }
            Event::Command(Command::Remove { chain, reply }) => {
                let result = chains
                    .remove(&chain)
                    .map(|native| {
                        let _ = engine.remove_chain(native);
                        shared.release_chain(chain);
                    })
                    .ok_or_else(|| "unknown JAM chain ID".to_string());
                let _ = reply.try_send(result);
            }
            Event::Response((chain, Some(message), stream)) => {
                if !chains.contains_key(&chain) {
                    continue;
                }
                if message.len() > shared.max_size {
                    *shared.fatal.lock() = Some("native response exceeds message limit".into());
                    break;
                }
                if let Ok(value) = serde_json::from_str::<Value>(&message) {
                    if let Some(id) = value.get("id") {
                        shared.pending.lock().remove(&(chain, id.to_string()));
                    }
                }
                if let Err(error) = invoke(callback, &message) {
                    *shared.fatal.lock() = Some(error);
                    break;
                }
                responses.push(response(chain, stream));
            }
            Event::Response((chain, None, _)) => {
                if chains.contains_key(&chain) {
                    *shared.fatal.lock() = Some("native response stream ended unexpectedly".into());
                    break;
                }
            }
        }
    }
    for (_, native) in chains {
        let _ = engine.remove_chain(native);
    }
    drop(responses);
    drop(engine);
    if let Err(error) = platform.shutdown() {
        *shared.fatal.lock() = Some(format!("native platform shutdown failed: {error}"));
    }
}

#[pymodule]
fn smoldot_jam(module: &Bound<'_, pyo3::types::PyModule>) -> PyResult<()> {
    module.add_class::<JamSmoldotClient>()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_ids_preserve_zero_and_string_identity() {
        for id in [
            serde_json::json!(0),
            serde_json::json!("0"),
            serde_json::json!(-1),
        ] {
            assert_eq!(
                request_id(&serde_json::json!({"jsonrpc":"2.0","method":"jam_block","id":id}))
                    .unwrap(),
                id
            );
        }
        for id in [Value::Null, serde_json::json!(true), serde_json::json!(1.5)] {
            assert!(
                request_id(&serde_json::json!({"jsonrpc":"2.0","method":"jam_block","id":id}))
                    .is_err()
            );
        }
    }

    #[test]
    fn provisional_policy_cannot_be_bypassed_by_raw_requests() {
        for (method, params) in [
            ("jam_verificationContext", serde_json::json!(["hash", true])),
            (
                "jam_stateValue",
                serde_json::json!(["hash", "root", "key", true]),
            ),
        ] {
            let request = serde_json::json!({"method":method,"params":params});
            assert!(enforce_read_policy(&request, false).is_err());
            assert!(enforce_read_policy(&request, true).is_ok());
        }
    }

    #[test]
    fn removing_a_chain_releases_only_its_ownership() {
        let shared = Shared {
            closed: AtomicBool::new(false),
            fatal: Mutex::new(None),
            chains: Mutex::new(HashMap::from([(1, false), (2, true)])),
            pending: Mutex::new(HashMap::from([
                ((1, "0".into()), RequestState::Sent),
                ((2, "0".into()), RequestState::Sent),
            ])),
            max_pending: 2,
            max_size: 1024,
        };
        shared.release_chain(1);
        assert_eq!(*shared.chains.lock(), HashMap::from([(2, true)]));
        assert_eq!(
            *shared.pending.lock(),
            HashMap::from([((2, "0".into()), RequestState::Sent)])
        );
    }

    #[test]
    fn cancellation_keeps_request_ownership_when_engine_inbox_is_full() {
        let sent = (0, "0".to_owned());
        let queued = (0, "\"0\"".to_owned());
        let shared = Shared {
            closed: AtomicBool::new(false),
            fatal: Mutex::new(None),
            chains: Mutex::new(HashMap::from([(0, false)])),
            pending: Mutex::new(HashMap::from([
                (sent.clone(), RequestState::Sent),
                (queued.clone(), RequestState::Queued),
            ])),
            max_pending: 2,
            max_size: 1024,
        };
        assert!(shared.cancel(0, &serde_json::json!(0)));
        assert!(shared.cancel(0, &serde_json::json!("0")));
        assert!(!shared.cancel(0, &serde_json::json!(0)));
        let mut attempts = Vec::new();
        let retry = shared
            .forward_cancellations(|chain, message| {
                attempts.push((chain, serde_json::from_str::<Value>(&message).unwrap()));
                Err(HandleRpcError::TooManyPendingRequests {
                    json_rpc_request: message,
                })
            })
            .unwrap();
        assert!(retry);
        assert_eq!(shared.pending.lock()[&sent], RequestState::CancelPending);
        assert_eq!(
            shared.pending.lock()[&queued],
            RequestState::CancelBeforeSend
        );
        assert!(!shared
            .forward_cancellations(|chain, message| {
                attempts.push((chain, serde_json::from_str::<Value>(&message).unwrap()));
                Ok(())
            })
            .unwrap());
        let notification =
            serde_json::json!({"jsonrpc":"2.0", "method":"jam_cancel", "params":[0]});
        assert_eq!(attempts, vec![(0, notification.clone()), (0, notification)]);
        assert_eq!(shared.pending.lock()[&sent], RequestState::CancelSent);
        // The terminal response frees the ID. A later owner does not inherit
        // the old request's cancellation.
        shared.pending.lock().insert(sent, RequestState::Queued);
        assert!(!shared
            .forward_cancellations(|_, _| panic!("stale cancellation"))
            .unwrap());
    }
}
