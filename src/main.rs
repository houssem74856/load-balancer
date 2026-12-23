use load_balancer::{BackendPickerKind, Config};

use std::net::SocketAddr;
use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;

/* env vars:
RUST_LOG={trace|debug|info|warn|error} info by default
LB_PICKER={round_robin|p2c} round_robin by default
*/
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let rust_log = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    println!("RUST_LOG={}", rust_log);
    tracing_subscriber::fmt().with_env_filter(rust_log).init();

    let addr = SocketAddr::from(([127, 0, 0, 1], 3000));
    let listener = TcpListener::bind(addr).await?;

    let admin_addr = SocketAddr::from(([127, 0, 0, 1], 3001)); //note: must be localhost, so it can only be reachable from within
    let admin_listener = TcpListener::bind(admin_addr).await?;

    let backends_addresses = vec![
        "localhost:8000".to_string(),
        "localhost:8001".to_string(),
        "localhost:8002".to_string(),
    ];

    let backend_picker = match std::env::var("LB_PICKER").as_deref() {
        Ok("p2c") => BackendPickerKind::P2cPeakEwma,
        _ => BackendPickerKind::RoundRobin,
    };
    println!("LB_PICKER={:?}", backend_picker);

    let config = Config {
        backend_picker,
        ..Config::default()
    };

    load_balancer::run(config, listener, admin_listener, backends_addresses).await
}
