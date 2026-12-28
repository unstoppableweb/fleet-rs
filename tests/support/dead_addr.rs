use std::net::SocketAddr;

use tokio::net::{TcpListener, TcpSocket, TcpStream};

/// An address that refuses connections. Keep the first part: it holds the port, so that no other
/// server gets it. The socket is connected, because macOS does not refuse a port that is only
/// bound: the client then waits for its time limit.
pub(crate) async fn dead_addr() -> ((TcpStream, TcpListener), SocketAddr) {
    let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let socket = TcpSocket::new_v4().unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let addr = socket.local_addr().unwrap();
    let stream = socket.connect(peer.local_addr().unwrap()).await.unwrap();
    ((stream, peer), addr)
}
