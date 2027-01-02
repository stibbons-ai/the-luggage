use std::{
    io::{BufRead, BufReader, Write},
    net::TcpListener,
    thread,
    time::Duration,
};

use luggage_domain::{DomainError, EffectStatus, ErrorCode};
use tokio::sync::oneshot;

use super::{read_body, transport_failure};

pub(crate) fn decoded_job_error(
    bytes: &[u8],
    http_ok: bool,
    id: &str,
    token: &str,
) -> serde_json::Value {
    let id = luggage_domain::JobId::new(id.into()).unwrap();
    let (success, decoded) =
        super::reply::decode(bytes, http_ok, super::Expected::Job(&id), token).unwrap();
    assert!(!success);
    decoded["error"].clone()
}

pub(crate) fn decode_ingest_failure(error: &DomainError) -> serde_json::Value {
    let id = luggage_domain::RequestId::new("attempt".into()).unwrap();
    let reply = serde_json::json!({"jsonrpc":"2.0","id":1,"result":{
        "isError":true,"structuredContent":crate::wire::error(error)
    }});
    let (success, decoded) = super::reply::decode(
        reply.to_string().as_bytes(),
        true,
        super::Expected::Ingest(&id),
        "example-credential",
    )
    .unwrap();
    assert!(!success);
    decoded["error"].clone()
}

const CHUNKED: &str = "HTTP/1.1 503 Service Unavailable\r\nConnection: close\r\nTransfer-Encoding: chunked\r\n\r\n2\r\nab\r\n2\r\ncd\r\n2\r\nef\r\n0\r\n\r\n";
const PARTIAL: &str =
    "HTTP/1.1 503 Service Unavailable\r\nConnection: close\r\nContent-Length: 6\r\n\r\nab";

async fn read_peer(reply: &'static str, cap: usize, stalled: bool) -> Result<Vec<u8>, DomainError> {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let (release, hold) = oneshot::channel::<()>();
    let peer = thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        let mut reader = BufReader::new(stream);
        loop {
            let mut line = String::new();
            assert_ne!(reader.read_line(&mut line).unwrap(), 0);
            if line == "\r\n" {
                break;
            }
        }
        reader.get_mut().write_all(reply.as_bytes()).unwrap();
        if stalled {
            let _ = hold.blocking_recv();
        }
    });
    let response = reqwest::Client::builder()
        .no_proxy()
        .read_timeout(Duration::from_secs(2))
        .build()
        .unwrap()
        .get(format!("http://{address}"))
        .send()
        .await
        .unwrap();
    let body = read_body("job", response, cap).await;
    drop(release);
    peer.join().unwrap();
    body
}

#[tokio::test]
async fn response_body_at_the_cap_is_read_in_full() {
    assert_eq!(read_peer(CHUNKED, 6, false).await.unwrap(), b"abcdef");
}

#[tokio::test]
async fn response_body_one_byte_over_the_cap_across_chunks_is_refused() {
    let error = read_peer(CHUNKED, 5, false).await.unwrap_err();
    assert_eq!(
        (error.code, error.cause),
        (ErrorCode::Overloaded, "server_unavailable")
    );
}

#[tokio::test]
async fn truncated_response_body_keeps_the_http_refusal() {
    let error = read_peer(PARTIAL, 6, false).await.unwrap_err();
    assert_eq!(
        (error.code, error.cause),
        (ErrorCode::Overloaded, "server_unavailable")
    );
}

#[tokio::test(start_paused = true)]
async fn connect_timeout_reports_not_applied() {
    struct StalledDns;
    impl reqwest::dns::Resolve for StalledDns {
        fn resolve(&self, _: reqwest::dns::Name) -> reqwest::dns::Resolving {
            Box::pin(std::future::pending())
        }
    }

    let transport = reqwest::Client::builder()
        .no_proxy()
        .dns_resolver(std::sync::Arc::new(StalledDns))
        .connect_timeout(Duration::from_secs(2))
        .build()
        .unwrap()
        .get("http://localhost")
        .send()
        .await
        .unwrap_err();
    assert!(
        transport.is_connect() && transport.is_timeout(),
        "{transport:?}"
    );
    let error = transport_failure("job", transport);
    assert_eq!(
        (error.code, error.cause, error.effect),
        (
            ErrorCode::TransportFailed,
            "server_unreachable",
            EffectStatus::NotApplied
        )
    );
}

#[tokio::test]
async fn stalled_response_body_reports_unknown_effect() {
    let error = read_peer(PARTIAL, 6, true).await.unwrap_err();
    assert_eq!(
        (error.code, error.cause, error.effect),
        (
            ErrorCode::DeadlineExceeded,
            "client_deadline",
            EffectStatus::Unknown
        )
    );
}
