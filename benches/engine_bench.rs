use claw_core::{ClawConfig, ClawEngine, ListOptions, MemoryRecord, MemoryType};
use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use std::path::PathBuf;
use tempfile::TempDir;

// ── helpers ──────────────────────────────────────────────────────────────────

async fn make_engine(dir: &TempDir) -> ClawEngine {
    let config = ClawConfig::builder()
        .db_path(dir.path().join("bench.db").to_str().unwrap())
        .build()
        .unwrap();
    ClawEngine::open(config).await.unwrap()
}

fn make_record(i: usize, tag: &str) -> MemoryRecord {
    MemoryRecord::new(
        &format!("memory record number {i} about {tag}"),
        MemoryType::Semantic,
        vec![tag.to_string()],
        None,
    )
}

fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

// ── FTS search at varying corpus sizes ───────────────────────────────────────

fn bench_fts_search(c: &mut Criterion) {
    let mut group = c.benchmark_group("fts_search");
    for &n in &[1_000usize, 10_000, 100_000] {
        group.throughput(Throughput::Elements(1));
        group.bench_with_input(BenchmarkId::from_parameter(n), &n, |b, &n| {
            let rt = rt();
            let dir = TempDir::new().unwrap();
            rt.block_on(async {
                let engine = make_engine(&dir).await;
                for i in 0..n {
                    let r = make_record(i, "benchmark");
                    engine.insert_memory(&r).await.unwrap();
                }
                b.to_async(&rt).iter(|| engine.fts_search("benchmark"));
            });
        });
    }
    group.finish();
}

// ── Tag search at 10k records ─────────────────────────────────────────────────

fn bench_tag_search(c: &mut Criterion) {
    let rt = rt();
    let dir = TempDir::new().unwrap();
    let engine = rt.block_on(async {
        let engine = make_engine(&dir).await;
        for i in 0..10_000 {
            let tag = if i % 2 == 0 { "even" } else { "odd" };
            let r = make_record(i, tag);
            engine.insert_memory(&r).await.unwrap();
        }
        engine
    });

    c.bench_function("tag_search_10k", |b| {
        b.to_async(&rt).iter(|| engine.search_by_tag("even"));
    });
}

// ── Cache hit vs miss latency ─────────────────────────────────────────────────

fn bench_cache(c: &mut Criterion) {
    let rt = rt();
    let dir = TempDir::new().unwrap();
    let (engine, warm_id) = rt.block_on(async {
        let engine = make_engine(&dir).await;
        let r = make_record(0, "cache-test");
        let id = engine.insert_memory(&r).await.unwrap();
        // Warm the cache.
        engine.get_memory(id).await.unwrap();
        (engine, id)
    });

    let mut group = c.benchmark_group("cache");
    group.bench_function("hit", |b| {
        b.to_async(&rt).iter(|| engine.get_memory(warm_id));
    });
    group.bench_function("miss", |b| {
        // Insert a new record on each iteration so we never hit the cache.
        b.to_async(&rt).iter(|| async {
            let r = make_record(99999, "miss");
            let id = engine.insert_memory(&r).await.unwrap();
            // Invalidate so the next call goes to disk.
            engine.update_memory(id, "updated").await.unwrap();
            engine.get_memory(id).await.unwrap()
        });
    });
    group.finish();
}

// ── Snapshot creation time ────────────────────────────────────────────────────

fn bench_snapshot(c: &mut Criterion) {
    let rt = rt();
    let dir = TempDir::new().unwrap();
    let snap_dir = TempDir::new().unwrap();
    let engine = rt.block_on(async {
        let config = ClawConfig::builder()
            .db_path(dir.path().join("bench.db").to_str().unwrap())
            .snapshot_dir(snap_dir.path().to_str().unwrap())
            .build()
            .unwrap();
        let engine = ClawEngine::open(config).await.unwrap();
        for i in 0..1_000 {
            let r = make_record(i, "snap");
            engine.insert_memory(&r).await.unwrap();
        }
        engine
    });

    c.bench_function("snapshot_create_1k", |b| {
        b.to_async(&rt).iter(|| engine.snapshot_create());
    });
}

// ── Concurrent insert throughput (4 writers) ──────────────────────────────────

fn bench_concurrent_insert(c: &mut Criterion) {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("concurrent.db");
    let engine = std::sync::Arc::new(rt.block_on(async {
        let config = ClawConfig::builder()
            .db_path(db_path.to_str().unwrap())
            .max_connections(8)
            .build()
            .unwrap();
        ClawEngine::open(config).await.unwrap()
    }));

    c.bench_function("concurrent_insert_4_writers", |b| {
        b.to_async(&rt).iter(|| {
            let engine = engine.clone();
            async move {
                let handles: Vec<_> = (0..4)
                    .map(|writer| {
                        let engine = engine.clone();
                        tokio::spawn(async move {
                            for i in 0..25 {
                                let r = make_record(writer * 1000 + i, "concurrent");
                                engine.insert_memory(&r).await.unwrap();
                            }
                        })
                    })
                    .collect();
                for h in handles {
                    h.await.unwrap();
                }
            }
        });
    });
}

// ── Pagination benchmark ──────────────────────────────────────────────────────

fn bench_pagination(c: &mut Criterion) {
    let rt = rt();
    let dir = TempDir::new().unwrap();
    let engine = rt.block_on(async {
        let engine = make_engine(&dir).await;
        for i in 0..5_000 {
            let r = make_record(i, "page");
            engine.insert_memory(&r).await.unwrap();
        }
        engine
    });

    c.bench_function("list_paginated_p1_limit50", |b| {
        b.to_async(&rt).iter(|| {
            engine.list_memories_paginated(
                None,
                ListOptions {
                    limit: 50,
                    cursor: None,
                },
            )
        });
    });
}

criterion_group!(
    benches,
    bench_fts_search,
    bench_tag_search,
    bench_cache,
    bench_snapshot,
    bench_concurrent_insert,
    bench_pagination,
);
criterion_main!(benches);
