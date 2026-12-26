use load_balancer::{BackendPickerKind, Config};

use metrics_exporter_prometheus::PrometheusBuilder;
use std::net::SocketAddr;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::signal::unix::{SignalKind, signal};
use tracing_subscriber::EnvFilter;

/* env vars:
RUST_LOG={trace|debug|info|warn|error}    default: info
LOG_FORMAT={text|json}                    default: text
LB_PICKER={round_robin|p2c}               default: round_robin
LB_BACKENDS=host:port,...                 default: localhost:8000,localhost:8001,localhost:8002
LB_ADDR=ip:port                           default: 127.0.0.1:3000
LB_ADMIN_ADDR=ip:port                     default: 127.0.0.1:3001
LB_HEALTH_ADDR=ip:port                    default: 127.0.0.1:3003
LB_METRICS_ADDR=ip:port                   default: 127.0.0.1:9000
LB_REQUEST_TIMEOUT_MS=milliseconds        default: 5000
LB_HEALTH_INTERVAL_MS=milliseconds        default: 5000
*/
fn env_or(name: &str, default: &str) -> String {
    let value = std::env::var(name).unwrap_or_else(|_| default.to_string());
    eprintln!("{name}={value}");
    value
}

async fn shutdown_signal() {
    let mut terminate_signal =
        signal(SignalKind::terminate()).expect("failed to listen for SIGTERM");

    tokio::select! {
        _ = terminate_signal.recv() => {}
        _ = tokio::signal::ctrl_c() => {}
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let rust_log = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    eprintln!("RUST_LOG={}", rust_log);
    let logs = tracing_subscriber::fmt().with_env_filter(rust_log);
    if env_or("LOG_FORMAT", "text") == "json" {
        logs.json().init();
    } else {
        logs.init();
    }

    let metrics_addr = env_or("LB_METRICS_ADDR", "127.0.0.1:9000").parse::<SocketAddr>()?;
    PrometheusBuilder::new()
        .with_http_listener(metrics_addr)
        .set_buckets(&[
            0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0,
        ])?
        .install()?;

    let addr = env_or("LB_ADDR", "127.0.0.1:3000").parse::<SocketAddr>()?;
    let listener = TcpListener::bind(addr).await?;

    let admin_addr = env_or("LB_ADMIN_ADDR", "127.0.0.1:3001").parse::<SocketAddr>()?; //note: must be localhost, so it can only be reachable from within
    let admin_listener = TcpListener::bind(admin_addr).await?;

    let health_addr = env_or("LB_HEALTH_ADDR", "127.0.0.1:3003").parse::<SocketAddr>()?;
    let health_listener = TcpListener::bind(health_addr).await?;

    let backends_addresses = env_or(
        "LB_BACKENDS",
        "localhost:8000,localhost:8001,localhost:8002",
    )
    .split(',')
    .map(|s| s.trim().to_string())
    .collect::<Vec<_>>();

    let backend_picker = match std::env::var("LB_PICKER").as_deref() {
        Ok("p2c") => BackendPickerKind::P2cPeakEwma,
        _ => BackendPickerKind::RoundRobin,
    };
    eprintln!("LB_PICKER={:?}", backend_picker);

    let request_timeout = Duration::from_millis(env_or("LB_REQUEST_TIMEOUT_MS", "5000").parse()?);

    let health_check_interval =
        Duration::from_millis(env_or("LB_HEALTH_INTERVAL_MS", "5000").parse()?);

    let config = Config {
        backend_picker,
        request_timeout,
        health_check_interval,
        ..Config::default()
    };

    load_balancer::run(
        config,
        listener,
        admin_listener,
        health_listener,
        backends_addresses,
        shutdown_signal(),
    )
    .await
}
