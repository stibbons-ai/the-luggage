use std::{
    io::{BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    thread,
    time::{Duration, Instant},
};

pub struct Request {
    pub line: String,
    pub body: Vec<u8>,
}

/// One request per connection. The test owns the joined server thread.
pub fn serve_once(listener: &TcpListener, response: impl FnOnce(Request) -> (u16, String)) {
    serve_raw_once(listener, |request, mut socket| {
        let (status, body) = response(request);
        write!(socket, "HTTP/1.1 {status} test\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}", body.len()).unwrap();
    });
}

pub fn serve_raw_once(listener: &TcpListener, response: impl FnOnce(Request, TcpStream)) {
    const TIMEOUT: Duration = Duration::from_secs(3);
    listener.set_nonblocking(true).unwrap();
    let deadline = Instant::now() + TIMEOUT;
    let socket = loop {
        match listener.accept() {
            Ok((socket, _)) => break socket,
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                assert!(
                    Instant::now() < deadline,
                    "timed out waiting for a peer request"
                );
                thread::sleep(Duration::from_millis(5));
            }
            Err(error) => panic!("peer accept failed: {error}"),
        }
    };
    socket.set_nonblocking(false).unwrap();
    socket.set_read_timeout(Some(TIMEOUT)).unwrap();
    socket.set_write_timeout(Some(TIMEOUT)).unwrap();
    response(read_request(&socket), socket);
}

fn read_request(socket: &TcpStream) -> Request {
    let mut read = BufReader::new(socket);
    let mut line = String::new();
    assert_ne!(read.read_line(&mut line).unwrap(), 0);
    let mut length = 0;
    loop {
        let mut header = String::new();
        assert_ne!(read.read_line(&mut header).unwrap(), 0);
        if header == "\r\n" {
            break;
        }
        if let Some((name, value)) = header.split_once(':')
            && name.eq_ignore_ascii_case("content-length")
        {
            length = value.trim().parse().unwrap();
        }
    }
    let mut body = vec![0; length];
    read.read_exact(&mut body).unwrap();
    Request { line, body }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{panic::catch_unwind, sync::mpsc};

    #[test]
    fn missing_request_fails_instead_of_waiting_forever() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let (done, result) = mpsc::channel();
        let server = thread::spawn(move || {
            let failed = catch_unwind(|| serve_once(&listener, |_| unreachable!())).is_err();
            done.send(failed).unwrap();
        });
        assert!(result.recv_timeout(Duration::from_secs(4)).unwrap());
        server.join().unwrap();
    }
}
