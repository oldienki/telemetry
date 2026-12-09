//! Heartbeat watcher: listens for server `{"type":"hb","srv_ts":…}` datagrams,
//! tracks live reachability (`alive`), and flips `degraded` when heartbeats stop.

use crate::serialize::{encode, now_micros, TelemetryPacket};
use serde::Deserialize;
use serde_json::Value;
use std::net::{SocketAddr, UdpSocket};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

/// Reserved wire topic for keepalive probes; the server refreshes the sender
/// session but never publishes it to the event bus.
const SESSION_TOPIC: &str = "_session";

/// Identity and wire format needed to serialize `_session` keepalive probes.
pub(crate) struct ProbeSpec {
    pub host_id: String,
    pub host_class: String,
    pub use_msgpack: bool,
}

#[derive(Deserialize)]
struct Heartbeat {
    #[serde(rename = "type")]
    kind: String,
    #[allow(dead_code)]
    srv_ts: u64,
}

fn send_session_probe(socket: &UdpSocket, server_addr: SocketAddr, probe: &ProbeSpec) {
    let packet = TelemetryPacket {
        topic: SESSION_TOPIC.to_string(),
        id: probe.host_id.clone(),
        class: probe.host_class.clone(),
        ts: now_micros(),
        payload: Value::Null,
    };
    if let Ok((bytes, _)) = encode(&packet, probe.use_msgpack) {
        let _ = socket.send_to(&bytes, server_addr);
    }
}

/// Spawn the watcher thread on `socket`. `server_addr` filters heartbeats to
/// datagrams from the ingest server only. `timeout` is the liveness window:
/// `alive` starts `false`, flips `true` once `"hb"` arrives, and flips back to
/// `false` (and `degraded` to `true`) when a gap exceeds `timeout`.
///
/// Watches are best-effort: the thread exits silently on socket errors.
pub(crate) fn spawn_watcher(
    socket: Arc<UdpSocket>,
    server_addr: SocketAddr,
    timeout: Duration,
    degraded: Arc<AtomicBool>,
    alive: Arc<AtomicBool>,
    stop: Arc<AtomicBool>,
    probe: ProbeSpec,
) -> JoinHandle<()> {
    std::thread::spawn(move || {
        // Read timeout keeps the loop responsive to `stop` and bounds how
        // long a stale check can be delayed by a blocked recv. It must stay
        // well below the liveness window or a single blocked recv would
        // itself exceed `timeout` and flap `degraded` right after a fresh
        // heartbeat.
        let read_timeout =
            (timeout / 4).clamp(Duration::from_millis(20), Duration::from_millis(200));
        if socket.set_read_timeout(Some(read_timeout)).is_err() {
            return;
        }
        let mut last_hb: Option<Instant> = None;
        // Send an initial `_session` keepalive probe immediately so an already-
        // running server can answer with heartbeats before the first window.
        send_session_probe(&socket, server_addr, &probe);
        let mut last_probe: Option<Instant> = Some(Instant::now());
        let mut buf = [0u8; 2048];
        while !stop.load(Ordering::Relaxed) {
            match socket.recv_from(&mut buf) {
                Ok((n, from)) => {
                    if from == server_addr {
                        if let Ok(hb) = serde_json::from_slice::<Heartbeat>(&buf[..n]) {
                            if hb.kind == "hb" {
                                last_hb = Some(Instant::now());
                            }
                        }
                    }
                }
                Err(e)
                    if e.kind() == std::io::ErrorKind::WouldBlock
                        || e.kind() == std::io::ErrorKind::TimedOut => {}
                Err(_) => break,
            }
            // Degrade only after at least one heartbeat has been seen; `alive`
            // remains `false` until the first valid heartbeat arrives.
            let (is_alive, stale) = match last_hb {
                Some(t) => {
                    let expired = t.elapsed() > timeout;
                    (!expired, expired)
                }
                None => (false, false),
            };
            alive.store(is_alive, Ordering::Relaxed);
            degraded.store(stale, Ordering::Relaxed);
            // While unreachable (`!is_alive`), send one `_session` keepalive
            // probe per `timeout` window so startup discovery and self-healing
            // recovery happen automatically.
            if !is_alive {
                if last_probe.is_none_or(|t| t.elapsed() >= timeout) {
                    send_session_probe(&socket, server_addr, &probe);
                    last_probe = Some(Instant::now());
                }
            } else {
                last_probe = None;
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn probe_spec() -> ProbeSpec {
        ProbeSpec {
            host_id: "h".into(),
            host_class: "c".into(),
            use_msgpack: false,
        }
    }

    fn drain_socket(server: &UdpSocket) {
        server.set_nonblocking(true).unwrap();
        let mut buf = [0u8; 2048];
        while server.recv_from(&mut buf).is_ok() {}
        server.set_nonblocking(false).unwrap();
    }

    #[test]
    fn watcher_sets_degraded_when_heartbeats_stop() {
        let server = UdpSocket::bind("127.0.0.1:0").unwrap();
        let server_addr = server.local_addr().unwrap();
        let client_sock = Arc::new(UdpSocket::bind("127.0.0.1:0").unwrap());
        let client_addr = client_sock.local_addr().unwrap();

        let degraded = Arc::new(AtomicBool::new(false));
        let alive = Arc::new(AtomicBool::new(false));
        let stop = Arc::new(AtomicBool::new(false));
        let handle = spawn_watcher(
            Arc::clone(&client_sock),
            server_addr,
            Duration::from_millis(150),
            Arc::clone(&degraded),
            Arc::clone(&alive),
            Arc::clone(&stop),
            probe_spec(),
        );
        assert!(!alive.load(Ordering::Relaxed));

        // Send a few heartbeats → alive = true, degraded = false.
        for _ in 0..3 {
            server
                .send_to(br#"{"type":"hb","srv_ts":1}"#, client_addr)
                .unwrap();
            std::thread::sleep(Duration::from_millis(40));
        }
        std::thread::sleep(Duration::from_millis(50));
        assert!(!degraded.load(Ordering::Relaxed));
        assert!(alive.load(Ordering::Relaxed));

        // Silence > timeout → degraded = true, alive = false.
        std::thread::sleep(Duration::from_millis(500));
        assert!(degraded.load(Ordering::Relaxed));
        assert!(!alive.load(Ordering::Relaxed));

        // Heartbeats resume → recovers. Assert inside the window: sleeping
        // past 150 ms would legitimately re-degrade the client.
        for _ in 0..3 {
            server
                .send_to(br#"{"type":"hb","srv_ts":2}"#, client_addr)
                .unwrap();
            std::thread::sleep(Duration::from_millis(40));
        }
        std::thread::sleep(Duration::from_millis(60));
        assert!(!degraded.load(Ordering::Relaxed));
        assert!(alive.load(Ordering::Relaxed));

        stop.store(true, Ordering::Relaxed);
        handle.join().unwrap();
    }

    #[test]
    fn watcher_ignores_non_heartbeat_datagrams() {
        let server = UdpSocket::bind("127.0.0.1:0").unwrap();
        let server_addr = server.local_addr().unwrap();
        let foreign = UdpSocket::bind("127.0.0.1:0").unwrap();
        let client_sock = Arc::new(UdpSocket::bind("127.0.0.1:0").unwrap());
        let client_addr = client_sock.local_addr().unwrap();

        let degraded = Arc::new(AtomicBool::new(false));
        let alive = Arc::new(AtomicBool::new(false));
        let stop = Arc::new(AtomicBool::new(false));
        let handle = spawn_watcher(
            Arc::clone(&client_sock),
            server_addr,
            Duration::from_millis(150),
            Arc::clone(&degraded),
            Arc::clone(&alive),
            Arc::clone(&stop),
            probe_spec(),
        );

        // Noise and heartbeats from a different address must not refresh liveness.
        server.send_to(b"random junk", client_addr).unwrap();
        foreign
            .send_to(br#"{"type":"hb","srv_ts":1}"#, client_addr)
            .unwrap();
        std::thread::sleep(Duration::from_millis(500));
        assert!(!degraded.load(Ordering::Relaxed)); // never saw a valid hb → stays false
        assert!(!alive.load(Ordering::Relaxed));

        stop.store(true, Ordering::Relaxed);
        handle.join().unwrap();
    }

    #[test]
    fn watcher_sends_initial_session_probe_and_flips_alive_on_heartbeat() {
        let server = UdpSocket::bind("127.0.0.1:0").unwrap();
        server
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let server_addr = server.local_addr().unwrap();
        let client_sock = Arc::new(UdpSocket::bind("127.0.0.1:0").unwrap());

        let degraded = Arc::new(AtomicBool::new(false));
        let alive = Arc::new(AtomicBool::new(false));
        let stop = Arc::new(AtomicBool::new(false));
        let handle = spawn_watcher(
            Arc::clone(&client_sock),
            server_addr,
            Duration::from_millis(300),
            Arc::clone(&degraded),
            Arc::clone(&alive),
            Arc::clone(&stop),
            probe_spec(),
        );
        assert!(!alive.load(Ordering::Relaxed));

        // Initial probe should arrive immediately without waiting for timeout.
        let mut buf = [0u8; 2048];
        let (n, from) = server.recv_from(&mut buf).unwrap();
        let v: serde_json::Value = serde_json::from_slice(&buf[..n]).unwrap();
        assert_eq!(v["topic"], "_session");
        assert!(!alive.load(Ordering::Relaxed));

        server
            .send_to(br#"{"type":"hb","srv_ts":1}"#, from)
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(1);
        while !alive.load(Ordering::Relaxed) {
            assert!(Instant::now() < deadline, "client never became alive");
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(!degraded.load(Ordering::Relaxed));

        stop.store(true, Ordering::Relaxed);
        handle.join().unwrap();
    }

    /// Drive the client into degraded state: one heartbeat, then silence.
    /// Returns once `degraded` is set. `server` receives probe datagrams.
    fn drive_degraded(
        server: &UdpSocket,
        client_addr: SocketAddr,
        degraded: &AtomicBool,
        timeout_ms: u64,
    ) {
        server
            .send_to(br#"{"type":"hb","srv_ts":1}"#, client_addr)
            .unwrap();
        std::thread::sleep(Duration::from_millis(40));
        drain_socket(server);
        let deadline = Instant::now() + Duration::from_millis(timeout_ms * 6);
        while !degraded.load(Ordering::Relaxed) {
            assert!(Instant::now() < deadline, "client never degraded");
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    #[test]
    fn degraded_watcher_sends_session_probe() {
        let server = UdpSocket::bind("127.0.0.1:0").unwrap();
        server
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let server_addr = server.local_addr().unwrap();
        let client_sock = Arc::new(UdpSocket::bind("127.0.0.1:0").unwrap());
        let client_addr = client_sock.local_addr().unwrap();

        let degraded = Arc::new(AtomicBool::new(false));
        let alive = Arc::new(AtomicBool::new(false));
        let stop = Arc::new(AtomicBool::new(false));
        let handle = spawn_watcher(
            Arc::clone(&client_sock),
            server_addr,
            Duration::from_millis(150),
            Arc::clone(&degraded),
            Arc::clone(&alive),
            Arc::clone(&stop),
            probe_spec(),
        );

        drive_degraded(&server, client_addr, &degraded, 150);

        // A `_session` probe must arrive at the server.
        let mut buf = [0u8; 2048];
        let (n, from) = server.recv_from(&mut buf).unwrap();
        assert_eq!(from, client_addr);
        let v: serde_json::Value = serde_json::from_slice(&buf[..n]).unwrap();
        assert_eq!(v["topic"], "_session");
        assert_eq!(v["id"], "h");
        assert_eq!(v["class"], "c");
        assert!(v["ts"].as_u64().unwrap() > 0);
        assert!(v["payload"].is_null());

        stop.store(true, Ordering::Relaxed);
        handle.join().unwrap();
    }

    #[test]
    fn probes_are_rate_limited_to_one_per_timeout() {
        let server = UdpSocket::bind("127.0.0.1:0").unwrap();
        server
            .set_read_timeout(Some(Duration::from_millis(80)))
            .unwrap();
        let server_addr = server.local_addr().unwrap();
        let client_sock = Arc::new(UdpSocket::bind("127.0.0.1:0").unwrap());
        let client_addr = client_sock.local_addr().unwrap();

        let degraded = Arc::new(AtomicBool::new(false));
        let alive = Arc::new(AtomicBool::new(false));
        let stop = Arc::new(AtomicBool::new(false));
        let handle = spawn_watcher(
            Arc::clone(&client_sock),
            server_addr,
            Duration::from_millis(150),
            Arc::clone(&degraded),
            Arc::clone(&alive),
            Arc::clone(&stop),
            probe_spec(),
        );

        drive_degraded(&server, client_addr, &degraded, 150);
        server
            .set_read_timeout(Some(Duration::from_millis(80)))
            .unwrap();

        // Over ~2.5 timeout windows of continued silence the server should
        // see at most 3 probes (one per window), never a flood.
        let mut count = 0u32;
        let end = Instant::now() + Duration::from_millis(380);
        while Instant::now() < end {
            let mut buf = [0u8; 2048];
            match server.recv_from(&mut buf) {
                Ok((n, _)) => {
                    let v: serde_json::Value = serde_json::from_slice(&buf[..n]).unwrap();
                    assert_eq!(v["topic"], "_session");
                    count += 1;
                }
                Err(e)
                    if e.kind() == std::io::ErrorKind::WouldBlock
                        || e.kind() == std::io::ErrorKind::TimedOut => {}
                Err(e) => panic!("recv failed: {e}"),
            }
        }
        assert!(count >= 1, "no probe received");
        assert!(count <= 3, "probe flood: {count} datagrams in 380ms");

        stop.store(true, Ordering::Relaxed);
        handle.join().unwrap();
    }

    #[test]
    fn heartbeat_reply_to_probe_recovers_client() {
        let server = UdpSocket::bind("127.0.0.1:0").unwrap();
        server
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let server_addr = server.local_addr().unwrap();
        let client_sock = Arc::new(UdpSocket::bind("127.0.0.1:0").unwrap());
        let client_addr = client_sock.local_addr().unwrap();

        let degraded = Arc::new(AtomicBool::new(false));
        let alive = Arc::new(AtomicBool::new(false));
        let stop = Arc::new(AtomicBool::new(false));
        let handle = spawn_watcher(
            Arc::clone(&client_sock),
            server_addr,
            Duration::from_millis(150),
            Arc::clone(&degraded),
            Arc::clone(&alive),
            Arc::clone(&stop),
            probe_spec(),
        );

        drive_degraded(&server, client_addr, &degraded, 150);

        // Wait for a probe, then answer with a heartbeat: the self-healing
        // loop a real server provides.
        let mut buf = [0u8; 2048];
        let (_, from) = server.recv_from(&mut buf).unwrap();
        server
            .send_to(br#"{"type":"hb","srv_ts":2}"#, from)
            .unwrap();

        let deadline = Instant::now() + Duration::from_secs(1);
        while degraded.load(Ordering::Relaxed) || !alive.load(Ordering::Relaxed) {
            assert!(Instant::now() < deadline, "client never recovered");
            std::thread::sleep(Duration::from_millis(20));
        }

        stop.store(true, Ordering::Relaxed);
        handle.join().unwrap();
    }

    #[test]
    fn msgpack_probe_decodes() {
        let server = UdpSocket::bind("127.0.0.1:0").unwrap();
        server
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let server_addr = server.local_addr().unwrap();
        let client_sock = Arc::new(UdpSocket::bind("127.0.0.1:0").unwrap());
        let client_addr = client_sock.local_addr().unwrap();

        let degraded = Arc::new(AtomicBool::new(false));
        let alive = Arc::new(AtomicBool::new(false));
        let stop = Arc::new(AtomicBool::new(false));
        let handle = spawn_watcher(
            Arc::clone(&client_sock),
            server_addr,
            Duration::from_millis(150),
            Arc::clone(&degraded),
            Arc::clone(&alive),
            Arc::clone(&stop),
            ProbeSpec {
                host_id: "h".into(),
                host_class: "c".into(),
                use_msgpack: true,
            },
        );

        drive_degraded(&server, client_addr, &degraded, 150);

        let mut buf = [0u8; 2048];
        let (n, _) = server.recv_from(&mut buf).unwrap();
        assert_ne!(buf[0], b'{'); // msgpack, not JSON
        let v: serde_json::Value = rmp_serde::from_slice(&buf[..n]).unwrap();
        assert_eq!(v["topic"], "_session");

        stop.store(true, Ordering::Relaxed);
        handle.join().unwrap();
    }
}
