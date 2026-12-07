//! Zero-admin user-space async TCP shaping proxy (`10 Mbps` token bucket + `25 ms` each-way
//! latency queue = `50 ms` RTT) for deterministic `backpressure_relay` verification.

use std::collections::VecDeque;
use std::net::SocketAddr;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// Spawns a shaped TCP proxy listening on `127.0.0.1:0` forwarding to `upstream`.
pub async fn spawn_shaped_proxy(
    upstream: SocketAddr,
    bytes_per_sec: u64,
    one_way_delay: Duration,
) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind shaper");
    let listen_addr = listener.local_addr().unwrap();

    let handle = tokio::spawn(async move {
        while let Ok((client, _)) = listener.accept().await {
            let _ = client.set_nodelay(true);
            tokio::spawn(async move {
                let Ok(server) = TcpStream::connect(upstream).await else {
                    return;
                };
                let _ = server.set_nodelay(true);
                let (cr, cw) = client.into_split();
                let (sr, sw) = server.into_split();
                let t1 = tokio::spawn(pump_shaped(cr, sw, bytes_per_sec, one_way_delay));
                let t2 = tokio::spawn(pump_shaped(sr, cw, bytes_per_sec, one_way_delay));
                let _ = tokio::join!(t1, t2);
            });
        }
    });

    (listen_addr, handle)
}

async fn pump_shaped<R, W>(
    mut reader: R,
    mut writer: W,
    bytes_per_sec: u64,
    one_way_delay: Duration,
) where
    R: AsyncReadExt + Unpin + Send + 'static,
    W: AsyncWriteExt + Unpin + Send + 'static,
{
    let (tx, mut rx) = tokio::sync::mpsc::channel::<(Instant, Vec<u8>)>(64);

    // Reader task stamps arrival time + one_way_delay (bounded channel propagates backpressure!)
    let reader_task = tokio::spawn(async move {
        let mut buf = vec![0u8; 16 * 1024];
        loop {
            match reader.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    let release_at = Instant::now() + one_way_delay;
                    if tx.send((release_at, buf[..n].to_vec())).await.is_err() {
                        break;
                    }
                }
            }
        }
    });

    // Token-bucket + delay-queue writer task
    let mut bucket: f64 = (bytes_per_sec as f64) * 0.05; // 50 ms burst allowance
    let max_bucket: f64 = (bytes_per_sec as f64) * 0.1;
    let mut last_refill = Instant::now();
    let mut pending: VecDeque<(Instant, Vec<u8>)> = VecDeque::new();

    loop {
        if pending.is_empty() {
            match rx.recv().await {
                Some(item) => pending.push_back(item),
                None => break,
            }
        }
        while let Ok(item) = rx.try_recv() {
            pending.push_back(item);
            if pending.len() >= 32 {
                break;
            }
        }

        let Some((release_at, chunk)) = pending.pop_front() else {
            continue;
        };

        // Enforce one-way propagation delay
        let now = Instant::now();
        if release_at > now {
            tokio::time::sleep_until(tokio::time::Instant::from_std(release_at)).await;
        }

        // Enforce token-bucket bandwidth cap
        let need = chunk.len() as f64;
        loop {
            let now = Instant::now();
            let dt = now.duration_since(last_refill).as_secs_f64();
            last_refill = now;
            bucket = (bucket + dt * (bytes_per_sec as f64)).min(max_bucket);
            if bucket >= need {
                bucket -= need;
                break;
            }
            let wait_secs = (need - bucket) / (bytes_per_sec as f64);
            tokio::time::sleep(Duration::from_secs_f64(wait_secs.max(0.001))).await;
        }

        if writer.write_all(&chunk).await.is_err() {
            break;
        }
    }

    let _ = writer.shutdown().await;
    reader_task.abort();
}
