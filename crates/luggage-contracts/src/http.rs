use std::{
    io::{BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    time::Duration,
};

pub struct Request {
    pub line: String,
    pub body: Vec<u8>,
}

/// One request per connection. The test owns the joined server thread.
pub fn serve_once(listener: &TcpListener, response: impl FnOnce(Request) -> (u16, String)) {
    let (mut socket, _) = listener.accept().unwrap();
    socket
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    let request = read_request(&socket);
    let (status, body) = response(request);
    write!(socket, "HTTP/1.1 {status} test\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}", body.len()).unwrap();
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
