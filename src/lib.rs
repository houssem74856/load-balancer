mod backend;
mod body;
mod health;
mod pool;

use crate::backend::{Backend, MAX_CONSECUTIVE_FAILURES_FOR_A_BACKEND};
use crate::body::{RequestBody, handle_body};
use crate::health::start_health_checker;
use crate::pool::ConnectionPools;

use arc_swap::ArcSwap;
use http_body_util::Empty;
use http_body_util::{BodyExt, Full, combinators::BoxBody};
use hyper::body::Bytes;
use hyper::client::conn::http1::SendRequest;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, Version};
use hyper_util::rt::TokioIo;
use hyper_util::server::graceful::GracefulShutdown;
use rand::RngExt;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tracing::{debug, error, info, instrument, warn};

#[derive(Debug, Clone)]
pub enum BackendPickerKind {
    RoundRobin,
    P2cPeakEwma,
}

#[derive(Debug, Clone)]
pub struct Config {
    pub health_check_interval: Duration,
    pub request_timeout: Duration,
    pub backend_picker: BackendPickerKind,
    pub ewma_tau: Duration,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            health_check_interval: Duration::from_secs(5),
            request_timeout: Duration::from_secs(5),
            backend_picker: BackendPickerKind::RoundRobin,
            ewma_tau: Duration::from_secs(10),
        }
    }
}

fn error_response(status: u16, msg: &str) -> Response<BoxBody<Bytes, hyper::Error>> {
    Response::builder()
        .status(status)
        .body(
            Full::new(Bytes::from(format!("{msg}\n")))
                .map_err(|e| match e {})
                .boxed(),
        )
        .unwrap()
}

const RETRIABLE_METHODS: &[Method] = &[
    Method::GET,
    Method::HEAD,
    Method::OPTIONS,
    Method::PUT,
    Method::DELETE,
];
const MAX_RETRY_ATTEMPTS_FOR_GET_CONNECTION: u8 = 3;

pub struct RetryBudget {
    tokens: AtomicU8,
    max_tokens: u8,
    retry_cost: u8,
}

impl RetryBudget {
    pub fn new(max_tokens: u8, retry_cost: u8) -> Self {
        RetryBudget {
            tokens: AtomicU8::new(max_tokens),
            max_tokens,
            retry_cost,
        }
    }

    fn report(&self) {
        metrics::gauge!("lb_retry_budget_tokens").set(self.tokens.load(Ordering::Relaxed) as f64);
    }

    pub fn deposit(&self) {
        let _ = self
            .tokens
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |t| {
                Some(t.saturating_add(1).min(self.max_tokens))
            });

        self.report();
    }

    pub fn try_withdraw(&self) -> bool {
        let allowed = self
            .tokens
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |t| {
                if t >= self.retry_cost {
                    Some(t - self.retry_cost)
                } else {
                    None
                }
            })
            .is_ok();

        self.report();

        allowed
    }
}

trait BackendPicker: Sync {
    fn pick_backend<'a>(&self, backends: Vec<&'a Backend>) -> &'a Backend;
}

pub struct RoundRobin {
    index: AtomicUsize,
}

impl RoundRobin {
    pub fn new() -> Self {
        Self {
            index: AtomicUsize::new(0),
        }
    }
}

impl BackendPicker for RoundRobin {
    fn pick_backend<'a>(&self, backends: Vec<&'a Backend>) -> &'a Backend {
        let backend = backends[self.index.fetch_add(1, Ordering::Relaxed) % backends.len()];

        backend
    }
}

pub struct P2cPeakEwma {}

impl P2cPeakEwma {
    pub fn new() -> Self {
        Self {}
    }
}

impl BackendPicker for P2cPeakEwma {
    fn pick_backend<'a>(&self, backends: Vec<&'a Backend>) -> &'a Backend {
        let len = backends.len();

        if len == 1 {
            return backends[0];
        }

        let mut rng = rand::rng();

        let i = rng.random_range(0..len);
        let offset = rng.random_range(1..len);
        let j = (i + offset) % len;

        let a = backends[i];
        let b = backends[j];

        if a.cost() <= b.cost() { a } else { b }
    }
}

enum ConnectionError {
    NoEnabledHealthyBackend,
    CouldNotConnect,
}

async fn get_connection<'a>(
    backends: &'a [Backend],
    connection_pools: &ConnectionPools,
    tried_backends: &mut Vec<&'a String>,
    retry_budget: &RetryBudget,
    backend_picker: &dyn BackendPicker,
) -> Result<(SendRequest<BoxBody<Bytes, hyper::Error>>, &'a Backend), ConnectionError> {
    let mut connection_result = None;
    let mut attempt_idx = 0;
    while (tried_backends.len() as u8) < MAX_RETRY_ATTEMPTS_FOR_GET_CONNECTION {
        if attempt_idx > 0 && !retry_budget.try_withdraw() {
            warn!("retry budget exhausted while getting a connection");
            break;
        }
        attempt_idx += 1;
        let ready_for_use_backends = backends
            .iter()
            .filter(|b| !tried_backends.contains(&&b.addr) && b.is_enabled_and_healthy())
            .collect::<Vec<_>>();

        if ready_for_use_backends.is_empty() {
            warn!("no enabled healthy backend available");
            return Err(ConnectionError::NoEnabledHealthyBackend);
        }

        let backend = backend_picker.pick_backend(ready_for_use_backends);
        debug!(backend = %backend.addr, attempt = attempt_idx, "routing to backend");

        match connection_pools.get_connection(&backend.addr).await {
            Ok(s) => {
                connection_result = Some((s, backend));
                break;
            }
            Err(e) => {
                warn!(backend = %backend.addr, error = ?e, "failed to get connection to backend");

                tried_backends.push(&backend.addr);

                if backend.consecutive_failures.fetch_add(1, Ordering::Relaxed) + 1
                    >= MAX_CONSECUTIVE_FAILURES_FOR_A_BACKEND
                {
                    warn!(backend = %backend.addr, "too many consecutive failures, marking backend unhealthy");
                    backend.healthy.store(false, Ordering::Relaxed);
                    connection_pools.empty_backend_connections(&backend.addr)
                }
            }
        };
    }

    match connection_result {
        Some((s, backend)) => Ok((s, backend)),
        None => Err(ConnectionError::CouldNotConnect),
    }
}

struct ActiveRequestGuard<'a> {
    backend: &'a Backend,
}

impl<'a> ActiveRequestGuard<'a> {
    fn new(backend: &'a Backend) -> Self {
        backend.active_requests.fetch_add(1, Ordering::Relaxed);
        Self { backend }
    }
}

impl Drop for ActiveRequestGuard<'_> {
    fn drop(&mut self) {
        self.backend.active_requests.fetch_sub(1, Ordering::Relaxed);
    }
}

type ClientResponseResult =
    Result<Response<BoxBody<Bytes, hyper::Error>>, Box<dyn std::error::Error + Send + Sync>>;

async fn track(response: impl Future<Output = ClientResponseResult>) -> ClientResponseResult {
    let start = Instant::now();

    let res = response.await;

    let status = match &res {
        Ok(r) => r.status().as_u16().to_string(),
        Err(_) => "error".to_string(),
    };
    metrics::counter!("lb_requests_total", "status" => status).increment(1);

    metrics::histogram!("lb_request_duration_seconds").record(start.elapsed().as_secs_f64());

    res
}

// #[instrument] puts logs from each run of this fn in their own span, `skip_all` stops the macro from attaching all fn arguments to the span
#[instrument(
    skip_all,
    fields(method = %req.method(), uri = %req.uri())
)]
async fn handle_connection(
    req: Request<hyper::body::Incoming>,
    backends: Arc<Vec<Backend>>,
    connection_pools: Arc<ConnectionPools>,
    retry_budget: Arc<RetryBudget>,
    backend_picker: Arc<dyn BackendPicker + Send + Sync>,
    request_timeout: Duration,
) -> Result<Response<BoxBody<Bytes, hyper::Error>>, Box<dyn std::error::Error + Send + Sync>> {
    //note: using BoxBody so I can return Incoming (streaming) to the client, while also being able to return Full responses for stuff like no healthy backend and stuff, which can't be done with Incoming only
    debug!(version = ?req.version(), headers = ?req.headers(), "incoming request");

    if !backends.iter().any(|b| b.is_enabled_and_healthy()) {
        warn!("no enabled healthy backend available");
        return Ok(error_response(503, "no healthy backend available"));
    }

    retry_budget.deposit();

    let (parts, body) = req.into_parts();
    let retriable = RETRIABLE_METHODS.contains(&parts.method);

    let mut body = if retriable {
        match handle_body(body).await {
            Ok(rb) => rb,
            Err(e) => {
                warn!(error = ?e, "stream error");
                return Ok(error_response(400, "recieve request failed"));
            }
        }
    } else {
        RequestBody::OneShot(body.boxed())
    };

    enum RequestError {
        Failed,
        TimedOut,
    }

    let mut req;
    let (mut res, mut sender, mut backend, mut last_error) = (None, None, None, None);
    let attempts_allowed = body.max_attempts();
    let mut tried_backends = Vec::new();
    for attempt_idx in 0..attempts_allowed {
        if attempt_idx > 0 {
            if !retry_budget.try_withdraw() {
                warn!(attempt = attempt_idx, "retry budget exhausted");
                break;
            }

            metrics::counter!("lb_retries_total").increment(1);
        }

        (sender, backend) = match get_connection(
            &backends,
            &connection_pools,
            &mut tried_backends,
            &retry_budget,
            &*backend_picker,
        )
        .await
        {
            Ok((sender, backend)) => (Some(sender), Some(backend)),
            Err(ConnectionError::NoEnabledHealthyBackend) => {
                return Ok(error_response(503, "no healthy backend available"));
            }
            Err(ConnectionError::CouldNotConnect) => {
                error!("could not connect to any backend");
                return Ok(error_response(502, "could not connect to backend"));
            }
        };

        let attempt_body = match &mut body {
            RequestBody::OneShot(b) => {
                std::mem::replace(b, Empty::new().map_err(|e| match e {}).boxed())
            }
            RequestBody::Retriable { bytes } => {
                Full::new(bytes.clone()).map_err(|e| match e {}).boxed()
            }
        };

        req = Request::from_parts(parts.clone(), attempt_body);
        let backend_addr = &backend.as_ref().unwrap().addr;
        let backend_consecutive_failures = &backend.as_ref().unwrap().consecutive_failures;
        let backend_healthy = &backend.as_ref().unwrap().healthy;

        let send_start = Instant::now();
        let _active_request_guard = ActiveRequestGuard::new(backend.as_ref().unwrap());
        match tokio::time::timeout(request_timeout, sender.as_mut().unwrap().send_request(req))
            .await
        {
            Ok(Ok(r)) => {
                let rtt_us = send_start.elapsed().as_micros() as u64;
                backend.as_ref().unwrap().update_rtt(rtt_us);
                metrics::counter!("lb_backend_attempts_total", "backend" => backend.as_ref().unwrap().addr.clone(), "outcome" => "ok").increment(1);
                res = Some(r);
                backend_consecutive_failures.store(0, Ordering::Relaxed);
                break;
            }
            Ok(Err(e)) => {
                //e.is_user() returns true if the error came from the user request body, in that case the backend shouldn't be blamed for it
                if e.is_user() {
                    debug!(error = ?e, "client request body failed");
                    return Ok(error_response(400, "client request body failed"));
                }

                //we are using request_timeout instead of how long the request took here, so this backend doesn't get good ewma score for returning errors fast
                backend
                    .as_ref()
                    .unwrap()
                    .update_rtt(request_timeout.as_micros() as u64);

                metrics::counter!("lb_backend_attempts_total", "backend" => backend.as_ref().unwrap().addr.clone(), "outcome" => "error").increment(1);
                warn!(backend = %backend_addr, attempt = attempt_idx, error = ?e, "sending request to backend failed");

                tried_backends.push(backend_addr);

                if backend_consecutive_failures.fetch_add(1, Ordering::Relaxed) + 1
                    >= MAX_CONSECUTIVE_FAILURES_FOR_A_BACKEND
                {
                    warn!(backend = %backend_addr, "too many consecutive failures, marking backend unhealthy");
                    backend_healthy.store(false, Ordering::Relaxed);
                    connection_pools.empty_backend_connections(backend_addr)
                }
                last_error = Some(RequestError::Failed);
            }
            Err(_) => {
                backend
                    .as_ref()
                    .unwrap()
                    .update_rtt(request_timeout.as_micros() as u64);

                metrics::counter!("lb_backend_attempts_total", "backend" => backend.as_ref().unwrap().addr.clone(), "outcome" => "timeout").increment(1);
                warn!(
                    backend = %backend_addr,
                    attempt = attempt_idx,
                    timeout_ms = request_timeout.as_millis() as u64,
                    "request to backend timed out"
                );

                tried_backends.push(backend_addr);

                if backend_consecutive_failures.fetch_add(1, Ordering::Relaxed) + 1
                    >= MAX_CONSECUTIVE_FAILURES_FOR_A_BACKEND
                {
                    warn!(backend = %backend_addr, "too many consecutive failures, marking backend unhealthy");
                    backend_healthy.store(false, Ordering::Relaxed);
                    connection_pools.empty_backend_connections(backend_addr)
                }
                last_error = Some(RequestError::TimedOut);
            }
        };
    }

    let (mut res, sender, backend_addr) = match res {
        Some(r) => (r, sender.unwrap(), &backend.as_ref().unwrap().addr),
        None => match last_error.unwrap() {
            RequestError::Failed => {
                error!(
                    "all attempts failed: last backend tried closed connection or failed mid-request"
                );
                return Ok(error_response(
                    502,
                    "backend closed connection or failed mid-request",
                ));
            }
            RequestError::TimedOut => {
                error!("all attempts failed: last tried backend timed out");
                return Ok(error_response(504, "request to backend timed out"));
            }
        },
    };

    if res.version() != Version::HTTP_10 {
        connection_pools.return_connection(backend_addr, sender);
    }

    *res.version_mut() = Version::HTTP_11;

    debug!(backend = %backend_addr, status = %res.status(), "response status");

    Ok(res.map(|b| b.boxed()))
}

async fn handle_admin_commands(
    admin_listener: TcpListener,
    backends: Arc<ArcSwap<Arc<Vec<Backend>>>>,
    connection_pools: Arc<ConnectionPools>,
    tau_ms: u64,
) {
    loop {
        let mut stream = match admin_listener.accept().await {
            Ok((stream, _)) => stream,
            Err(e) => {
                error!(error = %e, "admin: accept error");
                continue;
            }
        };
        let backends = Arc::clone(&backends);
        let connection_pools = Arc::clone(&connection_pools);

        tokio::spawn(async move {
            let mut buffer = [0u8; 256];
            let bytes_read = match stream.read(&mut buffer).await {
                Ok(bytes_read) => bytes_read,
                Err(e) => {
                    warn!(error = %e, "admin: read error");
                    return;
                }
            };

            let payload = buffer[..bytes_read].trim_ascii_end();
            let mut parts = payload.split(|&b| b == b' ');
            let action = parts.next();
            let backend_addr = parts.next();

            let response: &[u8] = match (action, backend_addr) {
                (Some(act), Some(addr))
                    if act == b"enable" || act == b"disable" || act == b"remove" =>
                {
                    let backends_guard = backends.load();
                    match backends_guard.iter().find(|b| b.addr.as_bytes() == addr) {
                        Some(backend) => {
                            if act == b"enable" {
                                backend.enable();
                                info!(backend = %backend.addr, "admin: backend enabled");
                                b"success: backend enabled"
                            } else if act == b"disable" {
                                backend.disable();
                                info!(backend = %backend.addr, "admin: backend disabled");
                                b"success: backend disabled"
                            } else {
                                backends.rcu(|current_backends| {
                                    let new_backends = current_backends
                                        .iter()
                                        .filter(|b| b.addr != backend.addr)
                                        .cloned()
                                        .collect::<Vec<_>>();

                                    Arc::new(new_backends)
                                });
                                connection_pools.pools.rcu(|current_pools| {
                                    let mut new_pools = (***current_pools).clone();
                                    new_pools.remove(&backend.addr);

                                    Arc::new(new_pools)
                                });
                                info!(backend = %backend.addr, "admin: backend removed");
                                b"success: backend removed"
                            }
                        }
                        None => {
                            warn!(
                                action = %String::from_utf8_lossy(act),
                                backend = %String::from_utf8_lossy(addr),
                                "admin: no matching backend found"
                            );
                            b"error: no matching backend found"
                        }
                    }
                }
                (Some(act), Some(addr)) if act == b"add" => match std::str::from_utf8(addr) {
                    Ok(addr) => {
                        let already_exists = backends.load().iter().any(|b| b.addr == addr);

                        if already_exists {
                            warn!(backend = %addr, "admin: address exists already");
                            b"error: address exists already"
                        } else {
                            connection_pools.pools.rcu(|current_pools| {
                                let mut new_pools = (***current_pools).clone();
                                new_pools
                                    .insert(addr.to_string(), Arc::new(Mutex::new(Vec::new())));

                                Arc::new(new_pools)
                            });

                            backends.rcu(|current_backends| {
                                let mut new_backends =
                                    current_backends.iter().cloned().collect::<Vec<_>>();
                                new_backends.push(Backend::new(addr.to_string(), tau_ms));

                                Arc::new(new_backends)
                            });

                            info!(backend = %addr, "admin: backend added");
                            b"success: backend added"
                        }
                    }
                    Err(_) => {
                        warn!("admin: address syntax error");
                        b"error: address syntax error"
                    }
                },
                _ => {
                    warn!("admin: syntax error");
                    b"error: syntax error"
                }
            };

            let _ = stream.write_all(response).await;
            let _ = stream.flush().await;
        });
    }
}

async fn handle_health_requests(
    health_listener: TcpListener,
    backends: Arc<ArcSwap<Arc<Vec<Backend>>>>,
    any_check_passed: Arc<AtomicBool>,
) {
    loop {
        let stream = match health_listener.accept().await {
            Ok((stream, _)) => stream,
            Err(e) => {
                error!(error = %e, "health: accept error");
                continue;
            }
        };
        let io = TokioIo::new(stream);
        let backends = Arc::clone(&backends);
        let any_check_passed = Arc::clone(&any_check_passed);

        tokio::spawn(async move {
            let service = service_fn(move |req| {
                let ready = any_check_passed.load(Ordering::Relaxed)
                    && backends.load().iter().any(|b| b.is_enabled_and_healthy());

                let status = match req.uri().path() {
                    "/livez" => 200,
                    "/readyz" if ready => 200,
                    "/readyz" => 503,
                    _ => 404,
                };

                async move {
                    Response::builder()
                        .status(status)
                        .body(Empty::<Bytes>::new())
                }
            });

            if let Err(e) = http1::Builder::new().serve_connection(io, service).await {
                warn!(error = ?e, "health: error serving connection");
            }
        });
    }
}

pub async fn run(
    config: Config,
    listener: TcpListener,
    admin_listener: TcpListener,
    health_listener: TcpListener,
    backends_addresses: Vec<String>,
    shutdown: impl std::future::Future<Output = ()>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    info!(
        lb_addr = ?listener.local_addr(),
        admin_addr = ?admin_listener.local_addr(),
        backends = ?backends_addresses,
        "starting load balancer"
    );

    let backends_addresses = backends_addresses
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>();

    let backend_picker: Arc<dyn BackendPicker + Send + Sync> = match config.backend_picker {
        BackendPickerKind::RoundRobin => Arc::new(RoundRobin::new()),
        BackendPickerKind::P2cPeakEwma => Arc::new(P2cPeakEwma::new()),
    };

    let retry_budget = Arc::new(RetryBudget::new(100, 10));

    let backends = Arc::new(ArcSwap::from_pointee(Arc::new(
        backends_addresses
            .iter()
            .map(|&addr| Backend::new(addr, config.ewma_tau.as_millis() as u64))
            .collect::<Vec<_>>(),
    )));

    let max_idle_per_host = 100;
    let idle_timeout = Duration::from_secs(30);
    let connection_pools = Arc::new(ConnectionPools::new(
        max_idle_per_host,
        idle_timeout,
        backends_addresses,
    ));

    let any_check_passed = Arc::new(AtomicBool::new(false));

    tokio::spawn(handle_admin_commands(
        admin_listener,
        Arc::clone(&backends),
        Arc::clone(&connection_pools),
        config.ewma_tau.as_millis() as u64,
    ));

    tokio::spawn(handle_health_requests(
        health_listener,
        Arc::clone(&backends),
        Arc::clone(&any_check_passed),
    ));

    tokio::spawn(start_health_checker(
        Arc::clone(&backends),
        config.health_check_interval,
        Arc::clone(&connection_pools),
        any_check_passed,
    ));

    let graceful = GracefulShutdown::new();
    tokio::pin!(shutdown);

    loop {
        let accepted = tokio::select! {
            accepted = listener.accept() => accepted,
            _ = &mut shutdown => break,
        };
        let stream = match accepted {
            Ok((stream, _)) => stream,
            Err(e) => {
                error!(error = %e, "accept error");
                continue;
            }
        };
        let io = TokioIo::new(stream);
        let backends = Arc::clone(&backends);
        let connection_pools = Arc::clone(&connection_pools);
        let retry_budget = Arc::clone(&retry_budget);
        let backend_picker = Arc::clone(&backend_picker);
        let watcher = graceful.watcher();

        tokio::task::spawn(async move {
            let service = service_fn(move |req| {
                track(handle_connection(
                    req,
                    Arc::clone(&backends.load()),
                    Arc::clone(&connection_pools),
                    Arc::clone(&retry_budget),
                    Arc::clone(&backend_picker),
                    config.request_timeout,
                ))
            });

            let connection = watcher.watch(http1::Builder::new().serve_connection(io, service));

            if let Err(e) = connection.await {
                warn!(error = ?e, "error serving connection");
            }
        });
    }

    drop(listener); // stop accepting
    info!("draining");

    tokio::select! {
        _ = graceful.shutdown() => info!("drained"),
        _ = tokio::time::sleep(Duration::from_secs(25)) => warn!("drain timed out"),
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn budget_never_grows_past_its_max() {
        let budget = RetryBudget::new(20, 10);

        for _ in 0..100 {
            budget.deposit();
        }

        assert!(budget.try_withdraw());
        assert!(budget.try_withdraw());
        assert!(!budget.try_withdraw());
    }
}
