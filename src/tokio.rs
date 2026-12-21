//! Async integration with the [tokio](https://tokio.rs) runtime, behind the
//! `tokio` feature.
//!
//! This feature requires Rust 1.85 or newer: its transitive dependencies
//! (`mio` -> `windows-sys` -> `windows-link`) ship edition-2024 manifests,
//! which older Cargos cannot parse. The rest of the crate keeps the 1.71 MSRV.
//!
//! [`AsyncPktInfoUdpSocket`] wraps [`PktInfoUdpSocket`] so that receiving can
//! be awaited inside a tokio task without blocking a worker thread.
//!
//! # Platform notes
//!
//! - On Unix (Linux, Android, macOS, iOS, and the BSDs), the wrapper uses
//!   [`tokio::io::unix::AsyncFd`]: the task parks on `readable()` and the
//!   actual `recvmsg` runs on a nonblocking socket via `try_io`, so it never
//!   blocks. The socket is set to nonblocking on construction; call
//!   [`AsyncPktInfoUdpSocket::set_nonblocking`] to change that.
//! - On Windows, `AsyncFd` does not exist (IOCP is a completion model, not a
//!   readiness model). Instead, a dedicated OS thread per socket performs the
//!   blocking `recvmsg` and forwards datagrams over a channel; awaiting the
//!   channel happens on tokio's blocking pool, so worker threads stay free.
//!   The cost is one extra OS thread per socket.
//!
//! # Example
//!
//! ```no_run
//! use socket_pktinfo::{AsyncPktInfoUdpSocket, PktInfo};
//! use std::net::{SocketAddr, UdpSocket};
//!
//! #[tokio::main]
//! async fn main() -> std::io::Result<()> {
//!     let socket =
//!         AsyncPktInfoUdpSocket::bind("0.0.0.0:8000".parse::<SocketAddr>().unwrap())?;
//!     let client = UdpSocket::bind("127.0.0.1:0")?;
//!     client.send_to(b"hello", socket.local_addr()?)?;
//!
//!     let (info, payload): (PktInfo, Vec<u8>) = socket.recv().await?;
//!     println!("{} bytes, destination {}", payload.len(), info.addr_dst);
//!     Ok(())
//! }
//! ```

use crate::{PktInfo, PktInfoUdpSocket};
use socket2::{Domain, SockAddr};
use std::io;
use std::net::SocketAddr;

/// Maximum size of a UDP datagram payload (IPv4 limit; IPv6 jumbograms beyond
/// this are truncated by the kernel on receive anyway).
const MAX_DATAGRAM: usize = 65536;

/// A datagram handed from the Windows receive thread to the async wrapper.
#[cfg(windows)]
type Datagram = (usize, PktInfo, Vec<u8>);

/// Channel receiver shared between the receive thread and `recv` calls.
#[cfg(windows)]
type DatagramReceiver =
    std::sync::Arc<std::sync::Mutex<std::sync::mpsc::Receiver<io::Result<Datagram>>>>;

/// A [`PktInfoUdpSocket`] that can be received from inside a tokio task
/// without blocking worker threads.
///
/// See the [module docs](self) for platform behavior.
pub struct AsyncPktInfoUdpSocket {
    local: SocketAddr,
    #[cfg(unix)]
    inner: tokio::io::unix::AsyncFd<PktInfoUdpSocket>,
    #[cfg(windows)]
    rx: DatagramReceiver,
    /// Independent std handle for sending (the sync socket itself is owned
    /// by the receive thread).
    #[cfg(windows)]
    std_handle: std::sync::Arc<std::sync::Mutex<std::net::UdpSocket>>,
}

impl AsyncPktInfoUdpSocket {
    /// Creates a new bound socket from a local address, e.g. `"0.0.0.0:8000"`
    /// parsed as a [`SocketAddr`].
    ///
    /// On Unix the socket is set to nonblocking, which is required for the
    /// `AsyncFd` integration to never block a worker thread.
    pub fn bind(addr: SocketAddr) -> io::Result<Self> {
        let domain = match addr {
            SocketAddr::V4(_) => Domain::IPV4,
            SocketAddr::V6(_) => Domain::IPV6,
        };
        let socket = PktInfoUdpSocket::new(domain)?;
        socket.bind(&SockAddr::from(addr))?;
        Self::from_pktinfo(socket)
    }

    /// Takes ownership of an existing socket (e.g. from
    /// `tokio::net::UdpSocket::into_std()`) and enables packet-info reception
    /// on it. The socket must already be bound.
    ///
    /// Enabling the option sets it for all future receives; datagrams received
    /// before the call carry no packet info.
    pub fn from_std(socket: std::net::UdpSocket) -> io::Result<Self> {
        Self::from_pktinfo(PktInfoUdpSocket::from_std(socket)?)
    }

    fn from_pktinfo(socket: PktInfoUdpSocket) -> io::Result<Self> {
        let local = socket.local_addr()?;
        // Keep an independent std handle so `send_to` works on Windows, where
        // the sync socket itself is moved into the dedicated receive thread.
        #[cfg(windows)]
        let std_clone = socket.try_clone_std()?;

        #[cfg(unix)]
        {
            // Nonblocking is required: `try_io` must never park the worker.
            socket.set_nonblocking(true)?;
            // SAFETY: `socket` is uniquely owned; no other handle to the fd
            // exists (the socket2 Socket inside was not cloned).
            let inner = unsafe { tokio::io::unix::AsyncFd::register(socket)? };
            Ok(Self { inner, local })
        }
        #[cfg(windows)]
        {
            let (tx, rx) = std::sync::mpsc::channel();
            std::thread::Builder::new()
                .name("pktinfo-recv".into())
                .spawn(move || {
                    let socket = socket;
                    loop {
                        let mut buf = vec![0u8; MAX_DATAGRAM];
                        match socket.recv(&mut buf) {
                            Ok((n, info)) => {
                                buf.truncate(n);
                                if tx.send(Ok((n, info, buf))).is_err() {
                                    break;
                                }
                            }
                            Err(e) => {
                                let _ = tx.send(Err(e));
                                break;
                            }
                        }
                    }
                })?;
            Ok(Self {
                rx: std::sync::Arc::new(std::sync::Mutex::new(rx)),
                std_handle: std::sync::Arc::new(std::sync::Mutex::new(std_clone)),
                local,
            })
        }
    }

    /// Returns the socket address that this socket was bound to.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        Ok(self.local)
    }

    /// Receives the next datagram, awaiting until one is available without
    /// blocking a tokio worker thread.
    ///
    /// Returns `(info, payload)` where `payload` is the datagram's bytes and
    /// `info.addr_dst` is the header destination address of the datagram. Note
    /// that `addr_dst` carries no port; the destination port is
    /// `self.local_addr()?.port()`.
    pub async fn recv(&self) -> io::Result<(PktInfo, Vec<u8>)> {
        #[cfg(unix)]
        {
            let mut buf = vec![0u8; MAX_DATAGRAM];
            let (n, info) = loop {
                let mut guard = self.inner.readable().await?;
                match guard.try_io(|inner| inner.get_ref().recv(&mut buf)) {
                    Ok(result) => break result?,
                    Err(_would_block) => continue,
                }
            };
            buf.truncate(n);
            Ok((info, buf))
        }
        #[cfg(windows)]
        {
            let rx = std::sync::Arc::clone(&self.rx);
            // The channel recv blocks, so run it on tokio's blocking pool;
            // the dedicated thread does the actual recvmsg.
            let received = tokio::task::spawn_blocking(move || rx.lock().unwrap().recv())
                .await
                .map_err(|_| io::Error::new(io::ErrorKind::Other, "recv blocking task panicked"))?;
            match received {
                Ok(Ok((_n, info, buf))) => Ok((info, buf)),
                Ok(Err(e)) => Err(e),
                Err(_) => Err(io::Error::new(
                    io::ErrorKind::NotConnected,
                    "recv thread ended",
                )),
            }
        }
    }

    /// Tries to receive a datagram without waiting.
    ///
    /// Returns `Ok(None)` immediately when no datagram is pending, instead of
    /// parking the task like [`recv`](Self::recv) does. On Unix this issues a
    /// single nonblocking receive and maps `WouldBlock` to `None`; on Windows
    /// it drains the receive thread's channel without blocking.
    ///
    /// On Windows note that the dedicated receive thread may still be inside
    /// `recvmsg` when this returns `None`: a datagram that arrives a moment
    /// later will be delivered to the channel, not lost. Callers that need to
    /// distinguish "empty right now" from "permanently drained" should treat
    /// `None` as "check again later", exactly as with
    /// [`tokio::sync::mprecv::Receiver::try_recv`].
    pub fn try_recv(&self) -> io::Result<Option<(PktInfo, Vec<u8>)>> {
        #[cfg(unix)]
        {
            // The socket is nonblocking (set in from_pktinfo), so a direct
            // recv never parks: an empty queue returns WouldBlock, which we
            // map to None. No AsyncFd guard is needed for a single attempt.
            let mut buf = vec![0u8; MAX_DATAGRAM];
            match self.inner.get_ref().recv(&mut buf) {
                Ok((n, info)) => {
                    buf.truncate(n);
                    Ok(Some((info, buf)))
                }
                Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => Ok(None),
                Err(e) => Err(e),
            }
        }
        #[cfg(windows)]
        {
            // The receive thread only pushes after a datagram arrives, so an
            // empty channel means "nothing pending right now".
            match self.rx.lock().unwrap().try_recv() {
                Ok(Ok((_n, info, buf))) => Ok(Some((info, buf))),
                Ok(Err(e)) => Err(e),
                Err(std::sync::mpsc::TryRecvError::Empty) => Ok(None),
                Err(std::sync::mpsc::TryRecvError::Disconnected) => Err(io::Error::new(
                    io::ErrorKind::NotConnected,
                    "recv thread ended",
                )),
            }
        }
    }

    /// Sends `buf` to `addr`.
    ///
    /// On Unix this is performed via `try_io` on the registered socket. On
    /// Windows it runs on the blocking pool, since the socket is shared with
    /// the dedicated receive thread.
    pub async fn send_to(&self, buf: &[u8], addr: SocketAddr) -> io::Result<usize> {
        #[cfg(unix)]
        {
            let sock_addr = SockAddr::from(addr);
            let mut guard = self.inner.writable().await?;
            loop {
                match guard.try_io(|inner| inner.get_ref().send_to(buf, &sock_addr)) {
                    Ok(result) => return result,
                    Err(_would_block) => {
                        guard = self.inner.writable().await?;
                    }
                }
            }
        }
        #[cfg(windows)]
        {
            let buf = buf.to_vec();
            // The sync socket is owned by the recv thread; send through the
            // independent std clone kept alongside it.
            let std_socket = self.std_handle.lock().unwrap().try_clone()?;
            tokio::task::spawn_blocking(move || std_socket.send_to(&buf, addr))
                .await
                .map_err(|_| io::Error::new(io::ErrorKind::Other, "send task panicked"))?
        }
    }
}

#[cfg(unix)]
impl std::fmt::Debug for AsyncPktInfoUdpSocket {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AsyncPktInfoUdpSocket")
            .field("local_addr", &self.local)
            .finish()
    }
}

#[cfg(windows)]
impl std::fmt::Debug for AsyncPktInfoUdpSocket {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AsyncPktInfoUdpSocket")
            .field("local_addr", &self.local)
            .finish()
    }
}

#[cfg(unix)]
impl std::os::unix::io::AsRawFd for AsyncPktInfoUdpSocket {
    fn as_raw_fd(&self) -> std::os::unix::io::RawFd {
        self.inner.get_ref().as_raw_fd()
    }
}

#[cfg(windows)]
impl std::os::windows::io::AsRawSocket for AsyncPktInfoUdpSocket {
    fn as_raw_socket(&self) -> std::os::windows::io::RawSocket {
        self.std_handle.lock().unwrap().as_raw_socket()
    }
}

impl AsyncPktInfoUdpSocket {
    /// Creates a new independently owned std UdpSocket from this socket.
    ///
    /// Note: the clone does not carry packet-info reception (that lives on
    /// the original socket); it shares the same underlying handle.
    pub fn try_clone_std(&self) -> io::Result<std::net::UdpSocket> {
        #[cfg(unix)]
        {
            self.inner.get_ref().try_clone_std()
        }
        #[cfg(windows)]
        {
            self.std_handle.lock().unwrap().try_clone()
        }
    }

    /// Returns a plain [`tokio::net::UdpSocket`] sharing this socket's handle,
    /// for APIs that require a `&tokio::net::UdpSocket`.
    ///
    /// # Datagram sharing
    ///
    /// A UDP socket has a single receive queue, and `dup`/`try_clone` shares
    /// it: each datagram is delivered to exactly one reader. If the other side
    /// also calls `recv`, datagrams are split between the two sockets (fine
    /// for load-balanced servers); if it only sends, there is no contention.
    /// The clone does not report packet info on receive — use this wrapper's
    /// [`recv`](Self::recv) when you need `addr_dst`.
    pub async fn to_tokio_socket(&self) -> io::Result<tokio::net::UdpSocket> {
        let std_socket = self.try_clone_std()?;
        tokio::net::UdpSocket::from_std(std_socket).map_err(|e| {
            io::Error::new(
                e.kind(),
                format!("could not convert cloned socket to tokio: {}", e),
            )
        })
    }

    /// Consumes the wrapper and returns the underlying socket as a plain
    /// [`tokio::net::UdpSocket`], leaving a single owner of the handle.
    ///
    /// This is the consuming counterpart of [`from_std`](Self::from_std): the
    /// socket survives the conversion, but packet-info reception does not —
    /// the returned socket uses plain `recv_from` without cmsg parsing. On
    /// Windows the dedicated receive thread ends when this wrapper drops.
    ///
    /// Use [`to_tokio_socket`](Self::to_tokio_socket) instead when you need
    /// to keep receiving with packet info while also handing a socket to
    /// other code.
    pub fn into_tokio_socket(self) -> io::Result<tokio::net::UdpSocket> {
        let std_socket = self.into_std()?;
        tokio::net::UdpSocket::from_std(std_socket).map_err(|e| {
            io::Error::new(
                e.kind(),
                format!("could not convert socket to tokio: {}", e),
            )
        })
    }

    /// Consumes the wrapper and returns the underlying [`std::net::UdpSocket`].
    ///
    /// Packet-info reception is enabled on the returned socket (the option
    /// lives on the fd), but reading packet info requires `recvmsg`; the std
    /// and tokio APIs discard control messages.
    pub fn into_std(self) -> io::Result<std::net::UdpSocket> {
        #[cfg(unix)]
        {
            Ok(self.inner.into_inner().into_std())
        }
        #[cfg(windows)]
        {
            // The std handle kept for the Windows send path is the same
            // socket; hand it over. The Arc may still be shared with an
            // in-flight recv, in which case the socket is cloned out.
            match std::sync::Arc::try_unwrap(self.std_handle) {
                Ok(mutex) => match mutex.into_inner() {
                    Ok(socket) => Ok(socket),
                    Err(poisoned) => Ok(poisoned.into_inner()),
                },
                Err(arc) => Ok(arc.lock().unwrap().try_clone()?),
            }
        }
    }
}
