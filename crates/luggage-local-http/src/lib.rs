use std::{
    io::{self, Read},
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    time::Duration,
};

use reqwest::blocking::Client;
pub use reqwest::{Method, Url};

pub fn loopback_url(value: &str) -> Option<Url> {
    let url = Url::parse(value).ok()?;
    let host = url.host_str()?;
    (url.scheme() == "http"
        && (host == "localhost"
            || host
                .trim_matches(['[', ']'])
                .parse::<IpAddr>()
                .is_ok_and(|ip| ip.is_loopback()))
        && url.username().is_empty()
        && url.password().is_none()
        && url.fragment().is_none())
    .then_some(url)
}

pub fn loopback_origin(value: &str) -> Option<Url> {
    loopback_url(value).filter(|url| url.path() == "/" && url.query().is_none())
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HttpError {
    Url,
    Client,
    Connect,
    Timeout,
    Transport,
    BodyTooLarge,
    BodyTruncated,
}

fn client_builder() -> reqwest::blocking::ClientBuilder {
    Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .resolve_to_addrs(
            "localhost",
            &[
                SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 0),
                SocketAddr::new(Ipv6Addr::LOCALHOST.into(), 0),
            ],
        )
        .connect_timeout(Duration::from_secs(1))
}

pub struct LocalHttp {
    origin: Url,
    client: Client,
}

pub struct Reply {
    pub status: u16,
    pub body: Vec<u8>,
}

impl Reply {
    pub fn success(&self) -> bool {
        (200..300).contains(&self.status)
    }
}

impl LocalHttp {
    /// Construction, requests and final drop must all run outside an async executor.
    pub fn new(url: &str) -> Result<Self, HttpError> {
        let origin = loopback_origin(url).ok_or(HttpError::Url)?;
        let client = client_builder().build().map_err(|_| HttpError::Client)?;
        Ok(Self { origin, client })
    }

    pub fn request(
        &self,
        method: Method,
        path: &str,
        query: Option<&str>,
        json: Option<Vec<u8>>,
        deadline: Duration,
        max_body: usize,
    ) -> Result<Reply, HttpError> {
        let mut url = self.origin.clone();
        url.set_path(path);
        url.set_query(query);
        let mut request = self.client.request(method, url).timeout(deadline);
        if let Some(json) = json {
            request = request
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(json);
        }
        let response = request.send().map_err(|error| {
            if error.is_connect() {
                HttpError::Connect
            } else if error.is_timeout() {
                HttpError::Timeout
            } else {
                HttpError::Transport
            }
        })?;
        let status = response.status().as_u16();
        if response
            .content_length()
            .is_some_and(|len| len > max_body as u64)
        {
            return Err(HttpError::BodyTooLarge);
        }
        let mut body = Vec::new();
        response
            .take(max_body as u64 + 1)
            .read_to_end(&mut body)
            .map_err(|error| {
                if error.kind() == io::ErrorKind::TimedOut
                    || error
                        .get_ref()
                        .and_then(|source| source.downcast_ref::<reqwest::Error>())
                        .is_some_and(reqwest::Error::is_timeout)
                {
                    HttpError::Timeout
                } else {
                    HttpError::BodyTruncated
                }
            })?;
        if body.len() > max_body {
            return Err(HttpError::BodyTooLarge);
        }
        Ok(Reply { status, body })
    }
}

#[cfg(test)]
mod tests {
    use std::{io::Write, net::TcpListener, sync::Arc, thread};

    use super::*;

    struct Refuse;
    impl reqwest::dns::Resolve for Refuse {
        fn resolve(&self, _: reqwest::dns::Name) -> reqwest::dns::Resolving {
            Box::pin(std::future::ready(Err("system resolver consulted".into())))
        }
    }

    #[test]
    fn localhost_never_reaches_the_resolver() {
        let peer = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = peer.local_addr().unwrap().port();
        let server = thread::spawn(move || {
            let (mut socket, _) = peer.accept().unwrap();
            let _ = socket.read(&mut [0; 1024]);
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                .unwrap();
        });
        let http = LocalHttp {
            origin: loopback_origin(&format!("http://localhost:{port}")).unwrap(),
            client: client_builder()
                .dns_resolver(Arc::new(Refuse))
                .build()
                .unwrap(),
        };
        let reply = http.request(Method::GET, "/", None, None, Duration::from_secs(3), 8);
        assert_eq!(reply.map(|reply| reply.status), Ok(200));
        server.join().unwrap();
    }
}
