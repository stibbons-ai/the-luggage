use std::{
    io::{self, IoSlice},
    net::SocketAddr,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};

use axum::{
    body::{Body, Bytes},
    serve::Listener,
};
use http_body::{Frame, SizeHint};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::{TcpListener, TcpStream},
    sync::OwnedSemaphorePermit,
    time::{Sleep, sleep},
};

const FRAME: usize = 16 * 1024;
const DISCARD_DEADLINE: Duration = Duration::from_secs(2);
const DISCARD_LIMIT: usize = 64 * 1024 * 1024;

pub(super) fn receipt(data: Bytes, permit: OwnedSemaphorePermit) -> Body {
    Body::new(Receipt(Bytes::from_owner(Chunk {
        data,
        _permit: permit,
    })))
}

struct Receipt(Bytes);

// Hyper's vectored queue owns each Bytes until written or discarded. A queued
// final frame can still hold the backing receipt after Hyper drops the body.
struct Chunk {
    data: Bytes,
    _permit: OwnedSemaphorePermit,
}

impl AsRef<[u8]> for Chunk {
    fn as_ref(&self) -> &[u8] {
        &self.data
    }
}

impl http_body::Body for Receipt {
    type Data = Bytes;
    type Error = std::convert::Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        let len = self.0.len().min(FRAME);
        Poll::Ready((len != 0).then(|| Ok(Frame::data(self.0.split_to(len)))))
    }

    fn is_end_stream(&self) -> bool {
        self.0.is_empty()
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(self.0.len() as u64)
    }
}

pub(super) struct TimedListener(pub TcpListener, pub Duration);

impl Listener for TimedListener {
    type Io = TimedStream;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        let (socket, addr) = Listener::accept(&mut self.0).await;
        (
            TimedStream {
                socket,
                deadline: self.1,
                stalled: None,
                linger: None,
                discarded: 0,
            },
            addr,
        )
    }

    fn local_addr(&self) -> io::Result<SocketAddr> {
        self.0.local_addr()
    }
}

pub(super) struct TimedStream {
    socket: TcpStream,
    deadline: Duration,
    stalled: Option<Pin<Box<Sleep>>>,
    linger: Option<Pin<Box<Sleep>>>,
    discarded: usize,
}

impl TimedStream {
    fn progress(
        &mut self,
        cx: &mut Context<'_>,
        poll: Poll<io::Result<usize>>,
    ) -> Poll<io::Result<usize>> {
        if poll.is_ready() {
            self.stalled = None;
            return poll;
        }
        if self
            .stalled
            .get_or_insert_with(|| Box::pin(sleep(self.deadline)))
            .as_mut()
            .poll(cx)
            .is_ready()
        {
            Poll::Ready(Err(io::ErrorKind::TimedOut.into()))
        } else {
            Poll::Pending
        }
    }
}

impl AsyncRead for TimedStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.socket).poll_read(cx, buf)
    }
}

impl AsyncWrite for TimedStream {
    fn is_write_vectored(&self) -> bool {
        self.socket.is_write_vectored()
    }

    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let poll = Pin::new(&mut self.socket).poll_write(cx, buf);
        self.progress(cx, poll)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let poll = Pin::new(&mut self.socket).poll_write_vectored(cx, buf);
        self.progress(cx, poll)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.socket).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        // Send FIN before discarding input so closing does not reset a peer still uploading.
        if self.linger.is_none() {
            std::task::ready!(Pin::new(&mut self.socket).poll_shutdown(cx))?;
            self.linger = Some(Box::pin(sleep(DISCARD_DEADLINE)));
        }
        if self
            .linger
            .as_mut()
            .expect("started")
            .as_mut()
            .poll(cx)
            .is_ready()
        {
            return Poll::Ready(Ok(()));
        }

        let mut scratch = [std::mem::MaybeUninit::uninit(); FRAME];
        for _ in 0..64 {
            let remaining = DISCARD_LIMIT - self.discarded;
            if remaining == 0 {
                return Poll::Ready(Ok(()));
            }
            let mut buf = ReadBuf::uninit(&mut scratch[..remaining.min(FRAME)]);
            match std::task::ready!(Pin::new(&mut self.socket).poll_read(cx, &mut buf)) {
                Ok(()) if !buf.filled().is_empty() => self.discarded += buf.filled().len(),
                _ => return Poll::Ready(Ok(())),
            }
        }
        cx.waker().wake_by_ref();
        Poll::Pending
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        future::poll_fn,
        io::{Read, Write},
        net::Shutdown,
        task::Waker,
    };
    use tokio::{io::AsyncWriteExt, time::Instant};

    async fn pair() -> (TimedStream, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        (
            TimedListener(listener, Duration::from_secs(30))
                .accept()
                .await
                .0,
            peer,
        )
    }

    #[tokio::test(start_paused = true)]
    async fn trickling_after_fin_does_not_extend_close_deadline() {
        let (mut stream, peer) = pair().await;
        let mut peer = peer.into_std().unwrap();
        peer.set_nonblocking(false).unwrap();
        peer.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        let pending = poll_fn(|cx| Poll::Ready(Pin::new(&mut stream).poll_shutdown(cx))).await;
        assert!(
            pending.is_pending(),
            "shutdown must leave time for unread input"
        );
        assert_eq!(peer.read(&mut [0]).unwrap(), 0, "FIN must go first");
        for expected in 1..=3 {
            tokio::time::advance(Duration::from_millis(500)).await;
            peer.write_all(b"x").unwrap();
            let started = std::time::Instant::now();
            poll_fn(|cx| {
                assert!(
                    Pin::new(&mut stream).poll_shutdown(cx).is_pending(),
                    "closed before the limit"
                );
                if stream.discarded == expected {
                    return Poll::Ready(());
                }
                assert!(
                    started.elapsed() < Duration::from_secs(2),
                    "trickle did not drain"
                );
                // Keep virtual time paused while the reactor delivers the byte.
                cx.waker().wake_by_ref();
                Poll::Pending
            })
            .await;
        }
        tokio::time::advance(Duration::from_millis(501)).await;
        assert!(matches!(
            poll_fn(|cx| Poll::Ready(Pin::new(&mut stream).poll_shutdown(cx))).await,
            Poll::Ready(Ok(()))
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_discards_at_most_sixty_four_mib_after_fin() {
        // Leave room beyond the discard limit for loopback socket buffers.
        const UPLOAD_MIB: usize = 96;
        let (mut stream, peer) = pair().await;
        let mut peer = peer.into_std().unwrap();
        peer.set_nonblocking(false).unwrap();
        peer.set_write_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        // Blocking I/O keeps the paused clock from auto-advancing during the upload.
        let sender = tokio::task::spawn_blocking(move || {
            let chunk = vec![b'x'; 1024 * 1024];
            for index in 0..UPLOAD_MIB {
                if let Err(error) = peer.write_all(&chunk) {
                    assert!(
                        matches!(
                            error.kind(),
                            io::ErrorKind::BrokenPipe | io::ErrorKind::ConnectionReset
                        ),
                        "{error}"
                    );
                    return index;
                }
            }
            peer.shutdown(Shutdown::Write).unwrap();
            UPLOAD_MIB
        });
        let start = Instant::now();
        stream.shutdown().await.unwrap();
        assert_eq!(
            start.elapsed(),
            Duration::ZERO,
            "byte limit must win before the timer"
        );
        assert_eq!(stream.discarded, 64 * 1024 * 1024);
        drop(stream);
        let mib = sender.await.unwrap();
        assert!(
            (63..UPLOAD_MIB).contains(&mib),
            "unexpected close after {mib} MiB"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn progress_resets_the_stall_timer() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let _peer = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let deadline = Duration::from_millis(50);
        let mut stream = TimedListener(listener, deadline).accept().await.0;
        let cx = &mut Context::from_waker(Waker::noop());
        assert!(stream.progress(cx, Poll::Pending).is_pending());
        assert!(matches!(
            stream.progress(cx, Poll::Ready(Ok(1))),
            Poll::Ready(Ok(1))
        ));
        sleep(deadline * 2).await;

        let started = Instant::now();
        let error = poll_fn(|cx| stream.progress(cx, Poll::Pending))
            .await
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        assert!(started.elapsed() >= deadline, "stale stall timer");
    }
}
