# socket-pktinfo

[![Build](https://github.com/pixsper/socket-pktinfo/actions/workflows/build.yml/badge.svg)](https://github.com/pixsper/socket-pktinfo/actions)
[![Cargo](https://img.shields.io/crates/v/socket-pktinfo.svg)](https://crates.io/crates/socket-pktinfo/)
[![docs.rs](https://img.shields.io/docsrs/socket-pktinfo)](https://docs.rs/socket-pktinfo/latest/socket_pktinfo/)
[![Rust version: 1.71+](https://img.shields.io/badge/rust%20version-1.71+-orange)](https://blog.rust-lang.org/2023/07/13/Rust-1.71.0/)

Small library to allow cross-platform handling of IP_PKTINFO and IPV6_PKTINFO with socket2 crate. Primary use case for this crate is to determine if a UDP packet was sent to a unicast, broadcast or multicast IP address. 

Supports Windows, Linux, macOS, FreeBSD and illumos, which are tested in CI, as well as NetBSD, OpenBSD and DragonFly BSD.

## Example

```rust
use socket2::Domain;
use socket_pktinfo::PktInfoUdpSocket;
use std::net::{Ipv4Addr, SocketAddrV4};

fn main() -> std::io::Result<()> {
    let mut buf = [0; 1024];
    let socket = PktInfoUdpSocket::new(Domain::IPV4)?;
    socket.bind(&SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 8000).into())?;

    match socket.recv(&mut buf) {
        Ok((bytes_received, info)) => {
            println!(
                "{} bytes received on interface index {} from src {} with destination ip {}",
                bytes_received, info.if_index, info.addr_src, info.addr_dst
            );
        }
        Err(e) => {
            eprintln!("Error receiving packet - {}", e);
        }
    }

    Ok(())
}
```
## Tokio support (feature `tokio`)

Enable the optional `tokio` feature to receive datagrams from inside a tokio
task without blocking worker threads. Note that this feature requires
**Rust 1.85 or newer** (its transitive dependencies via `mio`/`windows-sys`
use edition 2024 manifests); the rest of the crate keeps the 1.71 MSRV.

```toml
socket-pktinfo = { version = "0.4", features = ["tokio"] }
```

```rust
use socket_pktinfo::AsyncPktInfoUdpSocket;
use std::net::{SocketAddr, UdpSocket};

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let socket = AsyncPktInfoUdpSocket::bind("0.0.0.0:8000".parse::<SocketAddr>().unwrap())?;

    let client = UdpSocket::bind("127.0.0.1:0")?;
    client.send_to(b"hello", socket.local_addr()?)?;

    let (info, payload) = socket.recv().await?;
    println!(
        "{} bytes from src {} with destination ip {}",
        payload.len(), info.addr_src, info.addr_dst
    );
    Ok(())
}
```

On Unix the wrapper uses `tokio::io::unix::AsyncFd`; on Windows (where
`AsyncFd` does not exist) a dedicated receive thread forwards datagrams over
a channel, so tokio worker threads are never blocked on either platform.

If you only need a plain `std::net::UdpSocket` (e.g. for
`tokio::net::UdpSocket::from_std`), use `PktInfoUdpSocket::into_std()` or
`try_clone_std()` — no feature required. Note that packet info is not
available through the converted socket.

The conversion also works the other way: `PktInfoUdpSocket::from_std`
(and `AsyncPktInfoUdpSocket::from_std` with the feature) takes an existing
bound socket and enables packet-info reception on it:

```rust
let tokio_socket = tokio::net::UdpSocket::bind("0.0.0.0:8000").await?;
let socket = AsyncPktInfoUdpSocket::from_std(tokio_socket.into_std()?)?;
// socket.recv().await now reports info.addr_dst
```

Datagrams received *before* the conversion carry no packet info; the option
applies to receives after the call.

To hand the socket back to code expecting a plain `tokio::net::UdpSocket`,
use `to_tokio_socket()` (shares the handle, wrapper keeps receiving with
packet info) or `into_tokio_socket()` / `into_std()` (consumes the wrapper,
single owner; packet-info reception ends).

`AsyncPktInfoUdpSocket::try_recv` returns `Ok(None)` immediately when no
datagram is pending, for polling patterns that must not park the task:

```rust
match socket.try_recv()? {
    Some((info, payload)) => { /* handle it */ }
    None => { /* nothing pending right now */ }
}
```
