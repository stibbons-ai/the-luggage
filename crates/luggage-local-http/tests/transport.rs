use std::{
    io::{BufRead, BufReader, Write},
    net::{TcpListener, TcpStream},
    process::Command,
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

use luggage_local_http::{HttpError, LocalHttp, Method};

const WAIT: Duration = Duration::from_secs(3);

fn listener() -> TcpListener {
    TcpListener::bind("127.0.0.1:0").unwrap()
}

fn serve(
    listener: TcpListener,
    response: impl FnOnce(TcpStream) + Send + 'static,
) -> thread::JoinHandle<()> {
    thread::spawn(move || {
        listener.set_nonblocking(true).unwrap();
        let deadline = Instant::now() + WAIT;
        let stream = loop {
            match listener.accept() {
                Ok((stream, _)) => break stream,
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    assert!(Instant::now() < deadline, "peer received no request");
                    thread::sleep(Duration::from_millis(5));
                }
                Err(error) => panic!("{error}"),
            }
        };
        stream.set_nonblocking(false).unwrap();
        stream.set_read_timeout(Some(WAIT)).unwrap();
        stream.set_write_timeout(Some(WAIT)).unwrap();
        let mut read = BufReader::new(&stream);
        let mut line = String::new();
        loop {
            line.clear();
            assert_ne!(read.read_line(&mut line).unwrap(), 0);
            if line == "\r\n" {
                break;
            }
        }
        response(stream);
    })
}

fn http(listener: &TcpListener) -> LocalHttp {
    LocalHttp::new(&format!("http://{}", listener.local_addr().unwrap())).unwrap()
}

#[test]
fn ignores_environment_proxy() {
    const CHILD: &str = "LUGGAGE_HTTP_PROXY_TEST_CHILD";
    if let Some(proxy) = std::env::var_os(CHILD) {
        let peer = listener();
        let client = http(&peer);
        let server = serve(peer, |mut socket| {
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
                .unwrap();
        });
        let reply = client
            .request(Method::GET, "/", None, None, WAIT, 8)
            .unwrap();
        assert_eq!(reply.body, b"ok", "proxy {proxy:?} intercepted the request");
        server.join().unwrap();
        return;
    }
    let proxy = listener();
    let url = format!("http://{}", proxy.local_addr().unwrap());
    let output = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "ignores_environment_proxy"])
        .env(CHILD, &url)
        .env("http_proxy", &url)
        .env("HTTP_PROXY", &url)
        .env("ALL_PROXY", &url)
        .env("all_proxy", &url)
        .env("NO_PROXY", "")
        .env("no_proxy", "")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    proxy.set_nonblocking(true).unwrap();
    assert_eq!(
        proxy.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
}

#[test]
fn redirect_does_not_contact_its_destination() {
    let peer = listener();
    let target = listener();
    let destination = target.local_addr().unwrap();
    let client = http(&peer);
    let server = serve(peer, move |mut socket| {
        write!(socket, "HTTP/1.1 307 Temporary Redirect\r\nLocation: http://{destination}/secret\r\nContent-Length: 0\r\n\r\n").unwrap();
    });
    let reply = client.request(Method::POST, "/", None, None, Duration::from_millis(500), 8);
    server.join().unwrap();
    target.set_nonblocking(true).unwrap();
    assert_eq!(
        target.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
    assert_eq!(reply.unwrap().status, 307);
}

#[test]
fn distinguishes_deadlines_oversize_and_truncated_bodies() {
    const LENGTH: &str = "HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\n";
    for (response, limit, stall, expected) in [
        ("", 8, true, HttpError::Timeout),
        (LENGTH, 8, true, HttpError::Timeout),
        (LENGTH, 4, false, HttpError::BodyTooLarge),
        (
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n0\r\n\r\n",
            4,
            false,
            HttpError::BodyTooLarge,
        ),
        (LENGTH, 8, false, HttpError::BodyTruncated),
    ] {
        let peer = listener();
        let client = http(&peer);
        let (release, held) = mpsc::channel::<()>();
        let server = serve(peer, move |mut socket| {
            socket.write_all(response.as_bytes()).unwrap();
            if stall {
                let _ = held.recv_timeout(WAIT);
            }
        });
        let reply = client.request(
            Method::GET,
            "/",
            None,
            None,
            Duration::from_millis(300),
            limit,
        );
        drop(release);
        server.join().unwrap();
        assert_eq!(
            reply.err(),
            Some(expected),
            "{response:?} limit={limit} stall={stall}"
        );
    }
}
