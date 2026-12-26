use crate::{backend::Backend, pool::ConnectionPools};

use arc_swap::ArcSwap;
use http_body_util::{BodyExt, Empty};
use hyper::body::{Bytes, Incoming};
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::net::TcpStream;
use tracing::{Instrument, debug, info, instrument, warn};

const HEALTH_CHECK_PATH: &str = "/";
const HEALTH_CHECK_CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
const HEALTH_CHECK_RESPONSE_TIMEOUT: Duration = Duration::from_secs(2);
const CONSECUTIVE_SUCCESSES_TO_MARK_HEALTHY: u8 = 3;
const CONSECUTIVE_FAILURES_TO_MARK_UNHEALTHY: u8 = 1;

fn response_validator(res: Response<Incoming>) -> bool {
    res.status().is_success()
}

#[instrument(skip_all, fields(backend = %backend_addr))]
async fn http_health_check(backend_addr: &str) -> bool {
    let stream = match tokio::time::timeout(
        HEALTH_CHECK_CONNECT_TIMEOUT,
        TcpStream::connect(backend_addr),
    )
    .await
    {
        Ok(Ok(s)) => s,
        Ok(Err(e)) => {
            debug!(error = %e, "health check: connect failed");
            return false;
        }
        Err(_) => {
            debug!("health check: connect timed out");
            return false;
        }
    };
    let io = TokioIo::new(stream);
    let (mut sender, conn) = match hyper::client::conn::http1::handshake(io).await {
        Ok((s, conn)) => (s, conn),
        Err(e) => {
            debug!(error = ?e, "health check: handshake failed");
            return false;
        }
    };

    // a spawned task does not inherit the current span, so we attach it with .in_current_span()
    tokio::task::spawn(
        async move {
            if let Err(e) = conn.await {
                warn!(error = ?e, "health check connection failed");
            }
        }
        .in_current_span(),
    );

    let req = Request::builder()
        .method("GET")
        .uri(HEALTH_CHECK_PATH)
        .header("Host", backend_addr)
        .body(Empty::<Bytes>::new().map_err(|e| match e {}).boxed())
        .unwrap();

    match tokio::time::timeout(HEALTH_CHECK_RESPONSE_TIMEOUT, sender.send_request(req)).await {
        Ok(Ok(res)) => {
            let status = res.status();
            let ok = response_validator(res);
            if !ok {
                debug!(%status, "health check: unvalid response");
            }
            ok
        }
        Ok(Err(e)) => {
            debug!(error = ?e, "health check: request failed");
            false
        }
        Err(_) => {
            debug!("health check: response timed out");
            false
        }
    }
}

fn apply_health_result(
    backend: &Backend,
    passed: bool,
    connection_pools: &ConnectionPools,
    any_check_passed: &AtomicBool,
) {
    let was_healthy = backend.healthy.load(Ordering::Relaxed);
    let consecutive_successes = backend
        .health_check_consecutive_successes
        .load(Ordering::Relaxed);
    let consecutive_failures = backend
        .health_check_consecutive_failures
        .load(Ordering::Relaxed);

    debug!(
        backend = %backend.addr,
        passed,
        was_healthy,
        consecutive_successes,
        consecutive_failures,
        "health check finished"
    );

    if passed {
        any_check_passed.store(true, Ordering::Relaxed);

        if !was_healthy {
            let new_consecutive_successes = consecutive_successes.saturating_add(1);
            backend
                .health_check_consecutive_successes
                .store(new_consecutive_successes, Ordering::Relaxed);
            if new_consecutive_successes >= CONSECUTIVE_SUCCESSES_TO_MARK_HEALTHY {
                info!(backend = %backend.addr, "backend is back up");

                backend.healthy.store(true, Ordering::Relaxed);
                backend
                    .health_check_consecutive_successes
                    .store(0, Ordering::Relaxed);
                backend
                    .health_check_consecutive_failures
                    .store(0, Ordering::Relaxed);
                backend.consecutive_failures.store(0, Ordering::Relaxed);
            }
        } else {
            // a success while up breaks the failure streak
            backend
                .health_check_consecutive_failures
                .store(0, Ordering::Relaxed);
        }
    } else {
        if was_healthy {
            let new_consecutive_failures = consecutive_failures.saturating_add(1);
            backend
                .health_check_consecutive_failures
                .store(new_consecutive_failures, Ordering::Relaxed);
            if new_consecutive_failures >= CONSECUTIVE_FAILURES_TO_MARK_UNHEALTHY {
                warn!(backend = %backend.addr, "backend went down");

                backend.healthy.store(false, Ordering::Relaxed);
                backend
                    .health_check_consecutive_successes
                    .store(0, Ordering::Relaxed);
                backend
                    .health_check_consecutive_failures
                    .store(0, Ordering::Relaxed);
                connection_pools.empty_backend_connections(&backend.addr)
            }
        } else {
            // a failure while down breaks the success streak
            backend
                .health_check_consecutive_successes
                .store(0, Ordering::Relaxed);
        }
    }
}

pub async fn start_health_checker(
    backends: Arc<ArcSwap<Arc<Vec<Backend>>>>,
    interval: Duration,
    connection_pools: Arc<ConnectionPools>,
    any_check_passed: Arc<AtomicBool>,
) {
    info!(
        interval_ms = interval.as_millis() as u64,
        "health checker started"
    );
    let mut ticker = tokio::time::interval(interval);

    loop {
        ticker.tick().await;

        let mut handles = vec![];

        let backends_guard = backends.load();
        for backend_addr in backends_guard.iter().map(|backend| backend.addr.clone()) {
            let handle = tokio::spawn(async move {
                let healthy = http_health_check(&backend_addr).await;

                healthy
            });

            handles.push(handle);
        }

        for (backend, handle) in backends_guard.iter().zip(handles) {
            let passed = handle.await.unwrap();

            apply_health_result(backend, passed, &connection_pools, &any_check_passed);

            metrics::gauge!("lb_backend_up", "backend" => backend.addr.clone()).set(
                if backend.healthy.load(Ordering::Relaxed) {
                    1.0
                } else {
                    0.0
                },
            );
            metrics::gauge!("lb_backend_active_requests", "backend" => backend.addr.clone())
                .set(backend.active_requests.load(Ordering::Relaxed) as f64);
            metrics::gauge!("lb_pool_idle_connections", "backend" => backend.addr.clone())
                .set(connection_pools.idle_count(&backend.addr) as f64);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[allow(clippy::reversed_empty_ranges)]
    fn backend_needs_full_streak_to_flip_health_status() {
        let backend = Backend::new("test", 1000);
        let pools = ConnectionPools::new(1, Duration::from_secs(1), vec![]);
        let any_check_passed = AtomicBool::new(false);
        let apply = |passed| apply_health_result(&backend, passed, &pools, &any_check_passed);
        let healthy = || backend.healthy.load(Ordering::Relaxed);

        // healthy -> unhealthy: broken streaks first
        // no need to check streak if it only takes one to mark unhealthy
        if CONSECUTIVE_FAILURES_TO_MARK_UNHEALTHY != 1 {
            for _ in 1..CONSECUTIVE_FAILURES_TO_MARK_UNHEALTHY {
                apply(false);
            }
            apply(true);
            apply(false);

            assert!(healthy(), "went down without a full streak");
        }

        // then a full streak
        for _ in 0..CONSECUTIVE_FAILURES_TO_MARK_UNHEALTHY {
            apply(false);
        }
        assert!(!healthy(), "full failure streak didn't take it down");

        // unhealthy -> healthy: broken streaks first
        // no need to check streak if it only takes one to mark healthy
        if CONSECUTIVE_SUCCESSES_TO_MARK_HEALTHY != 1 {
            for _ in 1..CONSECUTIVE_SUCCESSES_TO_MARK_HEALTHY {
                apply(true);
            }
            apply(false);
            apply(true);

            assert!(!healthy(), "came back without a full streak");
        }

        // then a full streak
        for _ in 0..CONSECUTIVE_SUCCESSES_TO_MARK_HEALTHY {
            apply(true);
        }
        assert!(healthy(), "full success streak didn't bring it back");
    }
}
