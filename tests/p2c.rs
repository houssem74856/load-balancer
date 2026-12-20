mod common;

use common::{MockBackend, start_lb_with_config, wait_until};
use load_balancer::{BackendPickerKind, Config};

use std::net::SocketAddr;
use std::time::Duration;

fn p2c_config() -> Config {
    Config {
        backend_picker: BackendPickerKind::P2cPeakEwma,
        ..Config::default()
    }
}

async fn send_requests(lb_addr: SocketAddr, count: usize) {
    let client = reqwest::Client::new();
    for _ in 0..count {
        let res = client
            .get(format!("http://{lb_addr}/data"))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 200);
    }
}

#[tokio::test]
async fn slow_backend_gets_clearly_less_traffic() {
    let fast_1 = MockBackend::start_a_normal_backend("fast_1").await;
    let fast_2 = MockBackend::start_a_normal_backend("fast_2").await;
    let slow = MockBackend::start_a_slow_backend("slow", Duration::from_millis(50)).await;

    let (lb_addr, _) = start_lb_with_config(
        vec![
            fast_1.address.clone(),
            fast_2.address.clone(),
            slow.address.clone(),
        ],
        p2c_config(),
    )
    .await;

    send_requests(lb_addr, 100).await;

    assert!(
        slow.request_count() <= 5,
        "slow got {}",
        slow.request_count()
    );
    assert_eq!(
        fast_1.request_count() + fast_2.request_count() + slow.request_count(),
        100
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn equal_backends_share_concurrent_load() {
    let backend_1 = MockBackend::start_a_normal_backend("backend_1").await;
    let backend_2 = MockBackend::start_a_normal_backend("backend_2").await;

    let (lb_addr, _) = start_lb_with_config(
        vec![backend_1.address.clone(), backend_2.address.clone()],
        p2c_config(),
    )
    .await;

    let client = reqwest::Client::new();
    let mut handles = Vec::new();
    for _ in 0..200 {
        let client = client.clone();
        handles.push(tokio::spawn(async move {
            client
                .get(format!("http://{lb_addr}/data"))
                .send()
                .await
                .unwrap()
                .status()
        }));
    }
    for h in handles {
        assert_eq!(h.await.unwrap(), 200);
    }

    for b in [&backend_1, &backend_2] {
        assert!(
            (50..=150).contains(&b.request_count()),
            "got {}",
            b.request_count()
        );
    }
}

#[tokio::test]
async fn backend_that_was_slow_is_picked_again_once_it_recovers() {
    let steady = MockBackend::start_a_normal_backend("steady").await;
    let flaky = MockBackend::start_a_slow_backend("flaky", Duration::from_millis(100)).await;

    let config = Config {
        backend_picker: BackendPickerKind::P2cPeakEwma,
        ewma_tau: Duration::from_millis(200),
        ..Config::default()
    };
    let (lb_addr, _) =
        start_lb_with_config(vec![steady.address.clone(), flaky.address.clone()], config).await;

    send_requests(lb_addr, 20).await;
    assert!(flaky.request_count() <= 3);

    flaky.make_normal();
    let before = flaky.request_count();
    let client = reqwest::Client::new();
    wait_until(async || {
        client
            .get(format!("http://{lb_addr}/data"))
            .send()
            .await
            .unwrap();
        flaky.request_count() > before
    })
    .await;
}
