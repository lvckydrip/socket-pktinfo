//! Tests for the tokio integration (`AsyncPktInfoUdpSocket`).
//! Requires the `tokio` feature: `cargo test --features tokio`.
#![cfg(feature = "tokio")]

mod common;

use socket_pktinfo::AsyncPktInfoUdpSocket;
use std::net::{IpAddr, Ipv4Addr, SocketAddr, UdpSocket};
use std::time::Duration;

#[tokio::test]
async fn recv_metadata_matches_sync_path() {
    let socket = AsyncPktInfoUdpSocket::bind("0.0.0.0:0".parse().unwrap()).unwrap();
    let addr = socket.local_addr().unwrap();

    let sender = UdpSocket::bind(SocketAddr::new(IpAddr::from(Ipv4Addr::LOCALHOST), 0)).unwrap();
    sender
        .send_to(
            b"pktinfo",
            SocketAddr::new(IpAddr::from(Ipv4Addr::LOCALHOST), addr.port()),
        )
        .unwrap();

    let (info, payload) = socket.recv().await.unwrap();
    assert_eq!(info.addr_src, sender.local_addr().unwrap());
    assert_eq!(info.addr_dst, IpAddr::from(Ipv4Addr::LOCALHOST));
    assert_ne!(info.if_index, 0);
    // recv returns the datagram bytes, truncated to the actual length.
    assert_eq!(payload, b"pktinfo");
}

#[tokio::test]
async fn send_to_roundtrip() {
    let socket = AsyncPktInfoUdpSocket::bind("0.0.0.0:0".parse().unwrap()).unwrap();
    let addr = socket.local_addr().unwrap();

    let peer = UdpSocket::bind(SocketAddr::new(IpAddr::from(Ipv4Addr::LOCALHOST), 0)).unwrap();
    peer.set_read_timeout(Some(Duration::from_secs(2))).unwrap();

    let sent = socket
        .send_to(
            b"hello",
            SocketAddr::new(
                IpAddr::from(Ipv4Addr::LOCALHOST),
                peer.local_addr().unwrap().port(),
            ),
        )
        .await
        .unwrap();
    assert_eq!(sent, 5);

    let mut buf = [0u8; 32];
    let (n, from) = peer.recv_from(&mut buf).unwrap();
    assert_eq!(&buf[..n], b"hello");
    assert_eq!(from.port(), addr.port());
}

#[tokio::test]
async fn recv_does_not_block_worker_threads() {
    let socket = AsyncPktInfoUdpSocket::bind("0.0.0.0:0".parse().unwrap()).unwrap();
    let addr = socket.local_addr().unwrap();

    let ticks = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let heartbeat = {
        let ticks = std::sync::Arc::clone(&ticks);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_millis(25)).await;
                ticks.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
        })
    };

    let recv_task = {
        let socket = std::sync::Arc::new(socket);
        let socket = std::sync::Arc::clone(&socket);
        tokio::spawn(async move { socket.recv().await.unwrap() })
    };

    // While the recv task is parked, the heartbeat must keep advancing.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let ticks_during_wait = ticks.load(std::sync::atomic::Ordering::SeqCst);
    assert!(
        ticks_during_wait >= 4,
        "worker threads appear blocked: only {} ticks in 300ms",
        ticks_during_wait
    );

    let sender = UdpSocket::bind(SocketAddr::new(IpAddr::from(Ipv4Addr::LOCALHOST), 0)).unwrap();
    sender
        .send_to(
            b"pktinfo",
            SocketAddr::new(IpAddr::from(Ipv4Addr::LOCALHOST), addr.port()),
        )
        .unwrap();

    let (info, _payload) = recv_task.await.unwrap();
    assert_eq!(info.addr_dst, IpAddr::from(Ipv4Addr::LOCALHOST));
    heartbeat.abort();
}

#[tokio::test]
async fn from_std_converts_existing_tokio_socket() {
    // The use case from the issue thread: start with a plain tokio socket,
    // convert it, and packet info must work afterwards.
    let tokio_socket = tokio::net::UdpSocket::bind("0.0.0.0:0").await.unwrap();
    let addr = tokio_socket.local_addr().unwrap();

    let socket = AsyncPktInfoUdpSocket::from_std(tokio_socket.into_std().unwrap()).unwrap();
    assert_eq!(socket.local_addr().unwrap(), addr);

    let sender = UdpSocket::bind(SocketAddr::new(IpAddr::from(Ipv4Addr::LOCALHOST), 0)).unwrap();
    sender
        .send_to(
            b"pktinfo",
            SocketAddr::new(IpAddr::from(Ipv4Addr::LOCALHOST), addr.port()),
        )
        .unwrap();

    let (info, _payload) = socket.recv().await.unwrap();
    assert_eq!(info.addr_src, sender.local_addr().unwrap());
    assert_eq!(info.addr_dst, IpAddr::from(Ipv4Addr::LOCALHOST));
}

#[tokio::test]
async fn to_tokio_socket_shares_handle_for_external_apis() {
    // Case A: an external API needs a &tokio::net::UdpSocket (e.g. to send).
    let socket = AsyncPktInfoUdpSocket::bind("0.0.0.0:0".parse().unwrap()).unwrap();
    let addr = socket.local_addr().unwrap();

    let shared = socket.to_tokio_socket().await.unwrap();
    assert_eq!(shared.local_addr().unwrap(), addr);

    // The library-side socket can send...
    let peer = UdpSocket::bind(SocketAddr::new(IpAddr::from(Ipv4Addr::LOCALHOST), 0)).unwrap();
    peer.set_read_timeout(Some(std::time::Duration::from_secs(2)))
        .unwrap();
    shared
        .send_to(
            b"via-clone",
            SocketAddr::new(
                IpAddr::from(Ipv4Addr::LOCALHOST),
                peer.local_addr().unwrap().port(),
            ),
        )
        .await
        .unwrap();
    let mut buf = [0u8; 32];
    let (n, _) = peer.recv_from(&mut buf).unwrap();
    assert_eq!(&buf[..n], b"via-clone");

    // ...and the wrapper still receives with packet info (no datagrams were
    // sent to it in this test, so send one).
    let client = UdpSocket::bind(SocketAddr::new(IpAddr::from(Ipv4Addr::LOCALHOST), 0)).unwrap();
    client
        .send_to(
            b"pktinfo",
            SocketAddr::new(IpAddr::from(Ipv4Addr::LOCALHOST), addr.port()),
        )
        .unwrap();
    let (info, _payload) = socket.recv().await.unwrap();
    assert_eq!(info.addr_dst, IpAddr::from(Ipv4Addr::LOCALHOST));
}

#[tokio::test]
async fn try_recv_returns_none_when_empty_and_some_when_pending() {
    let socket = AsyncPktInfoUdpSocket::bind("0.0.0.0:0".parse().unwrap()).unwrap();
    let addr = socket.local_addr().unwrap();

    // Nothing sent yet: try_recv must return None immediately, not block.
    assert!(socket.try_recv().unwrap().is_none());

    let sender = UdpSocket::bind(SocketAddr::new(IpAddr::from(Ipv4Addr::LOCALHOST), 0)).unwrap();
    sender
        .send_to(
            b"pktinfo",
            SocketAddr::new(IpAddr::from(Ipv4Addr::LOCALHOST), addr.port()),
        )
        .unwrap();

    // The datagram is in the kernel queue; on Windows it may take a moment for
    // the receive thread to move it into the channel, so allow a brief spin.
    let mut got = None;
    for _ in 0..200 {
        if let Some((info, payload)) = socket.try_recv().unwrap() {
            got = Some((info, payload));
            break;
        }
        tokio::task::yield_now().await;
    }
    let (info, payload) = got.expect("try_recv never returned the datagram");
    assert_eq!(payload, b"pktinfo");
    assert_eq!(info.addr_dst, IpAddr::from(Ipv4Addr::LOCALHOST));

    // Drained again.
    assert!(socket.try_recv().unwrap().is_none());
}

#[tokio::test]
async fn into_tokio_socket_consuming_conversion_keeps_socket_alive() {
    let socket = AsyncPktInfoUdpSocket::bind("0.0.0.0:0".parse().unwrap()).unwrap();
    let addr = socket.local_addr().unwrap();

    // Consume the wrapper; the same socket must come back out.
    let tokio_socket = socket.into_tokio_socket().unwrap();
    assert_eq!(tokio_socket.local_addr().unwrap(), addr);

    // Round-trip through the converted socket.
    let peer = UdpSocket::bind(SocketAddr::new(IpAddr::from(Ipv4Addr::LOCALHOST), 0)).unwrap();
    peer.set_read_timeout(Some(std::time::Duration::from_secs(2)))
        .unwrap();
    tokio_socket
        .send_to(
            b"after-convert",
            SocketAddr::new(
                IpAddr::from(Ipv4Addr::LOCALHOST),
                peer.local_addr().unwrap().port(),
            ),
        )
        .await
        .unwrap();
    let mut buf = [0u8; 32];
    let (n, _) = peer.recv_from(&mut buf).unwrap();
    assert_eq!(&buf[..n], b"after-convert");

    // And inbound datagrams reach the converted tokio socket too.
    let client = UdpSocket::bind(SocketAddr::new(IpAddr::from(Ipv4Addr::LOCALHOST), 0)).unwrap();
    client
        .send_to(
            b"inbound",
            SocketAddr::new(IpAddr::from(Ipv4Addr::LOCALHOST), addr.port()),
        )
        .unwrap();
    let (n, from) = tokio_socket.recv_from(&mut buf).await.unwrap();
    assert_eq!(&buf[..n], b"inbound");
    assert_eq!(from.port(), client.local_addr().unwrap().port());
}
