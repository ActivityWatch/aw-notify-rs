//! Exercise the same HTTP client and response mapping as the server monitor.
use aw_client_rust::blocking::AwClient;
use std::{thread, time::Duration};

#[test]
fn server_info_accepts_old_and_new_save_status_payloads() {
    let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
    let port = server.server_addr().to_ip().unwrap().port();
    let responses = [
        r#"{"hostname":"h","version":"v0.13.2","testing":false,"device_id":"x"}"#,
        r#"{"hostname":"h","version":"v0.14.4","testing":false,"device_id":"x","writes_failing":false}"#,
        r#"{"hostname":"h","version":"v0.14.4","testing":false,"device_id":"x","writes_failing":true}"#,
    ];
    let worker = thread::spawn(move || {
        for body in responses {
            let request = server
                .recv_timeout(Duration::from_secs(5))
                .unwrap()
                .unwrap();
            assert_eq!(request.url(), "/api/0/info");
            request
                .respond(tiny_http::Response::from_string(body).with_header(
                    tiny_http::Header::from_bytes("Content-Type", "application/json").unwrap(),
                ))
                .unwrap();
        }
    });
    let client = AwClient::new("127.0.0.1", port, "test-notify-save-status").unwrap();
    for expected in [false, false, true] {
        let info = client.get_info().ok();
        assert!(
            info.is_some(),
            "a reachable older server is still available"
        );
        assert_eq!(info.map(|info| info.writes_failing), Some(expected));
    }
    worker.join().unwrap();
}
