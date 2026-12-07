//! Stage 1 Group Commit benchmark (`harness = false`).
//!
//! Measures sustained concurrent pure-metadata write throughput & P95 commit latency
//! and verifies the `>= 150 RPC/s` target SLO.

use sheepcote_storage::{sha256_hex, StorageCommand, StorageHandle};
use std::sync::Arc;
use std::time::Instant;
use tempfile::TempDir;

fn main() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("tokio runtime");

    rt.block_on(async {
        let dir = TempDir::new().expect("tempdir");
        let storage = StorageHandle::open(dir.path(), 64).expect("open storage");
        let now = storage.now_ms();
        let payload = b"group-commit-bench-payload".to_vec();
        let sha = sha256_hex(&payload);

        // Warm up
        for i in 0..32 {
            storage
                .execute(StorageCommand::StorePutInline {
                    namespace: "warmup".into(),
                    key: format!("w{i}"),
                    bytes: payload.clone(),
                    sha256: sha.clone(),
                    expected_version: None,
                    ttl_seconds: None,
                    content_encoding: None,
                    now_ms: now,
                })
                .await
                .expect("warmup");
        }

        let workers = 32usize;
        let ops_per_worker = 40usize;
        let total_ops = workers * ops_per_worker;
        let latencies = Arc::new(std::sync::Mutex::new(Vec::with_capacity(total_ops)));

        let start = Instant::now();
        let mut handles = Vec::with_capacity(workers);
        for w in 0..workers {
            let s = storage.clone();
            let p = payload.clone();
            let h = sha.clone();
            let lats = Arc::clone(&latencies);
            handles.push(tokio::spawn(async move {
                let mut local = Vec::with_capacity(ops_per_worker);
                for i in 0..ops_per_worker {
                    let t0 = Instant::now();
                    s.execute(StorageCommand::StorePutInline {
                        namespace: "bench".into(),
                        key: format!("w{w}-k{i}"),
                        bytes: p.clone(),
                        sha256: h.clone(),
                        expected_version: None,
                        ttl_seconds: None,
                        content_encoding: None,
                        now_ms: now,
                    })
                    .await
                    .expect("bench write");
                    local.push(t0.elapsed().as_secs_f64() * 1000.0);
                }
                lats.lock().unwrap().extend(local);
            }));
        }

        for h in handles {
            h.await.expect("join");
        }
        let elapsed = start.elapsed();
        let throughput = (total_ops as f64) / elapsed.as_secs_f64();

        let mut all_lats = latencies.lock().unwrap();
        all_lats.sort_by(|a, b| a.partial_cmp(b).unwrap());
        let p50 = all_lats[all_lats.len() / 2];
        let p95 = all_lats[(all_lats.len() * 95) / 100];

        println!(
            "group_commit_bench: ops={total_ops} elapsed={:.3}s throughput={:.1} RPC/s p50={:.2}ms p95={:.2}ms",
            elapsed.as_secs_f64(),
            throughput,
            p50,
            p95
        );

        assert!(
            throughput >= 150.0,
            "Group Commit throughput {:.1} RPC/s fell below 150 RPC/s SLO",
            throughput
        );
    });
}
