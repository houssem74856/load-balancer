mod common;

use common::{MockBackend, start_lb};

use std::net::SocketAddr;
use std::time::Duration;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

//promises 100 bytes of body, sends only 5, then disconnects when the stream is dropped at the end of the fn
async fn send_aborted_request(lb_addr: SocketAddr, method: &str) {
    let mut stream = TcpStream::connect(lb_addr).await.unwrap();
    stream
        .write_all(
            format!(
                "{method} /data HTTP/1.1\r\n\
                 Host: localhost\r\n\
                 Content-Length: 100\r\n\
                 \r\n\
                 hello"
            )
            .as_bytes(),
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn client_aborting_a_buffered_request_never_reaches_the_backend() {
    let backend_1 = MockBackend::start_a_normal_backend("backend_1").await;

    let lb_addr = start_lb(vec![backend_1.address.clone()]).await;

    send_aborted_request(lb_addr, "PUT").await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(backend_1.request_count(), 0);

    //the lb should still function correctly
    let res = reqwest::get(format!("http://{lb_addr}/data"))
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
    assert_eq!(backend_1.request_count(), 1);
}

#[tokio::test]
async fn clients_aborting_streamed_requests_dont_get_the_backend_marked_unhealthy() {
    let backend_1 = MockBackend::start_a_normal_backend("backend_1").await;

    let lb_addr = start_lb(vec![backend_1.address.clone()]).await;

    //3 times because that is how many failures it takes to mark a backend unhealthy
    for _ in 0..3 {
        send_aborted_request(lb_addr, "POST").await;
    }
    tokio::time::sleep(Duration::from_millis(200)).await;

    //the backend should be healthy and respond successfully
    let res = reqwest::get(format!("http://{lb_addr}/data"))
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
}
