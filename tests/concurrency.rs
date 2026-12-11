mod common;

use common::{MockBackend, start_lb};

//multi_thread so requests run in parallel
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_requests_are_all_served_and_split_evenly() {
    let backend_1 = MockBackend::start_a_normal_backend("backend_1").await;
    let backend_2 = MockBackend::start_a_normal_backend("backend_2").await;

    let lb_addr = start_lb(vec![backend_1.address.clone(), backend_2.address.clone()]).await;

    let client = reqwest::Client::new();
    let mut handles = Vec::new();
    for _ in 0..200 {
        let client = client.clone();
        handles.push(tokio::task::spawn(async move {
            let res = client
                .get(format!("http://{lb_addr}/data"))
                .send()
                .await
                .unwrap();
            res.status()
        }));
    }

    for handle in handles {
        assert_eq!(handle.await.unwrap(), 200);
    }

    assert_eq!(backend_1.request_count(), 100);
    assert_eq!(backend_2.request_count(), 100);
}
