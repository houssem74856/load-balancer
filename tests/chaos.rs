mod common;

use common::{MockBackend, start_lb_with_config, wait_until};
use load_balancer::Config;

use rand::{RngExt, SeedableRng, rngs::StdRng};
use std::{
    fs::OpenOptions,
    io::Write,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

const ALLOWED_STATUSES: [u16; 4] = [200, 502, 503, 504];

fn format_time() -> String {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();

    let time_of_day = secs % 86_400;
    let hour = time_of_day / 3600;
    let minute = (time_of_day % 3600) / 60;
    let second = time_of_day % 60;

    format!("{hour:02}:{minute:02}:{second:02}")
}

fn log_the_run(tag: &str, seed: u64, seconds: u64) {
    if let Ok(mut file) = OpenOptions::new()
        .create(true)
        .append(true)
        .open("tests/logs/lb_chaos_runs.log")
    {
        let ts = format_time();
        let _ = writeln!(file, "{ts} {tag} CHAOS_SEED={seed} CHAOS_SECONDS={seconds}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lb_survives_random_backend_failures_and_recovers() {
    //pass the same CHAOS_SEED and CHAOS_SECONDS to replay the same failure sequence of a previous run
    let seconds = std::env::var("CHAOS_SECONDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(10);
    let seed = std::env::var("CHAOS_SEED")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or_else(|| {
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos() as u64
        });
    log_the_run("RUN", seed, seconds);
    let mut rng = StdRng::seed_from_u64(seed);

    let mut backends = Vec::new();
    for _ in 0..4 {
        backends.push(MockBackend::start_a_normal_backend("backend").await);
    }

    //short timeouts so hanging backends and recovery don't take seconds
    let config = Config {
        health_check_interval: Duration::from_millis(100),
        request_timeout: Duration::from_millis(300),
        ..Config::default()
    };
    let (lb_addr, _) =
        start_lb_with_config(backends.iter().map(|b| b.address.clone()).collect(), config).await;

    let deadline = Instant::now() + Duration::from_secs(seconds);
    let client = reqwest::Client::new();
    let url = format!("http://{lb_addr}/data");

    let mut clients = Vec::new();
    for i in 0..10 {
        let client = client.clone();
        let url = url.clone();
        clients.push(tokio::task::spawn(async move {
            let mut statuses = Vec::new();
            while Instant::now() < deadline {
                // half GET (retriable) half POST (non-retriable)
                let request = if i % 2 == 0 {
                    client.get(&url)
                } else {
                    client.post(&url).body("hello")
                };

                let res = tokio::time::timeout(Duration::from_secs(5), request.send())
                    .await
                    .expect("lb didn't answer within 5 seconds")
                    .expect("request failed");

                let status = res.status().as_u16();
                assert!(
                    ALLOWED_STATUSES.contains(&status),
                    "unexpected status {status}"
                );
                statuses.push(status);

                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            statuses
        }));
    }

    //meanwhile, every 30ms a random backend gets a random behavior
    while Instant::now() < deadline {
        let backend = &backends[rng.random_range(0..backends.len())];
        match rng.random_range(0..5) {
            0 => backend.make_normal(),
            1 => backend.make_closing(),
            2 => backend.make_hanging(),
            3 => backend.fail_health_checks(),
            _ => backend.pass_health_checks(),
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }

    let mut statuses = Vec::new();
    for client_task in clients {
        statuses.extend(client_task.await.unwrap());
    }
    for status in ALLOWED_STATUSES {
        println!(
            "{status}: {}",
            statuses.iter().filter(|&&s| s == status).count()
        );
    }

    //heal everything, then every backend has to get traffic again, otherwise one is stuck unhealthy or the health checker died
    for backend in &backends {
        backend.make_normal();
        backend.pass_health_checks();
    }
    let counts_before = backends
        .iter()
        .map(|b| b.request_count())
        .collect::<Vec<_>>();
    wait_until(async || {
        client.get(&url).send().await.unwrap();
        backends
            .iter()
            .zip(&counts_before)
            .all(|(backend, &before)| backend.request_count() > before)
    })
    .await;

    log_the_run("PASS", seed, seconds);
}
