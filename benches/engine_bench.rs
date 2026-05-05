use std::sync::Arc;

use claw_core::{ClawConfig, ClawEngine, MemoryRecord, MemoryType};
use criterion::{criterion_group, criterion_main, Criterion};
use tempfile::TempDir;
use uuid::Uuid;

async fn make_engine_with_paths(
    db_path: &std::path::Path,
    snapshot_dir: Option<&std::path::Path>,
) -> ClawEngine {
    let mut builder = ClawConfig::builder().db_path(db_path);
    if let Some(dir) = snapshot_dir {
        builder = builder.snapshot_dir(dir);
    }
    let config = builder.build().expect("config");
    ClawEngine::open(config).await.expect("engine")
}

fn make_record(i: usize, tags: Vec<String>) -> MemoryRecord {
    MemoryRecord::new(
        format!("memory {i} contains test query and benchmark content"),
        MemoryType::Semantic,
        tags,
        None,
    )
}

fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime")
}

fn seed_records(rt: &tokio::runtime::Runtime, engine: &ClawEngine, n: usize) {
    rt.block_on(async {
        for i in 0..n {
            let record = make_record(i, vec!["bench-tag".to_string()]);
            engine.insert_memory(&record).await.expect("insert");
        }
    });
}

fn bench_fts_search_1k(c: &mut Criterion) {
    let rt = rt();
    let dir = TempDir::new().expect("tempdir");
    let db_path = dir.path().join("fts_1k.db");
    let engine = rt.block_on(make_engine_with_paths(&db_path, None));
    seed_records(&rt, &engine, 1_000);

    c.bench_function("bench_fts_search_1k", |b| {
        b.to_async(&rt).iter(|| engine.fts_search("test query"));
    });
}

fn bench_fts_search_10k(c: &mut Criterion) {
    let rt = rt();
    let dir = TempDir::new().expect("tempdir");
    let db_path = dir.path().join("fts_10k.db");
    let engine = rt.block_on(make_engine_with_paths(&db_path, None));
    seed_records(&rt, &engine, 10_000);

    c.bench_function("bench_fts_search_10k", |b| {
        b.to_async(&rt).iter(|| engine.fts_search("test query"));
    });
}

fn bench_fts_search_100k(c: &mut Criterion) {
    let rt = rt();
    let dir = TempDir::new().expect("tempdir");
    let db_path = dir.path().join("fts_100k.db");
    let engine = rt.block_on(make_engine_with_paths(&db_path, None));
    seed_records(&rt, &engine, 100_000);

    c.bench_function("bench_fts_search_100k", |b| {
        b.to_async(&rt).iter(|| engine.fts_search("test query"));
    });
}

fn bench_tag_search_10k(c: &mut Criterion) {
    let rt = rt();
    let dir = TempDir::new().expect("tempdir");
    let db_path = dir.path().join("tag_10k.db");
    let engine = rt.block_on(make_engine_with_paths(&db_path, None));

    rt.block_on(async {
        for i in 0..10_000 {
            let tags = vec![
                "t1".to_string(),
                "t2".to_string(),
                "t3".to_string(),
                "t4".to_string(),
                if i % 3 == 0 {
                    "needle".to_string()
                } else {
                    "other".to_string()
                },
            ];
            let record = make_record(i, tags);
            engine.insert_memory(&record).await.expect("insert");
        }
    });

    c.bench_function("bench_tag_search_10k", |b| {
        b.to_async(&rt)
            .iter(|| engine.search_by_tag_paginated("needle", 200, 0));
    });
}

fn bench_cache_hit(c: &mut Criterion) {
    let rt = rt();
    let dir = TempDir::new().expect("tempdir");
    let db_path = dir.path().join("cache_hit.db");
    let engine = rt.block_on(make_engine_with_paths(&db_path, None));

    let ids: Vec<Uuid> = rt.block_on(async {
        let mut out = Vec::with_capacity(100);
        for i in 0..100 {
            let record = make_record(i, vec!["cache-hit".to_string()]);
            let id = record.id;
            engine.insert_memory(&record).await.expect("insert");
            out.push(id);
        }
        for id in &out {
            let _ = engine.get_memory(*id).await.expect("warm");
        }
        out
    });

    c.bench_function("bench_cache_hit", |b| {
        b.to_async(&rt).iter(|| async {
            for id in &ids {
                let _ = engine.get_memory(*id).await.expect("hit");
            }
        });
    });
}

fn bench_cache_miss(c: &mut Criterion) {
    let rt = rt();
    let dir = TempDir::new().expect("tempdir");
    let db_path = dir.path().join("cache_miss.db");
    let engine = rt.block_on(make_engine_with_paths(&db_path, None));

    let miss_ids: Vec<Uuid> = (0..100).map(|_| Uuid::new_v4()).collect();
    c.bench_function("bench_cache_miss", |b| {
        b.to_async(&rt).iter(|| async {
            for id in &miss_ids {
                let _ = engine.get_memory(*id).await;
            }
        });
    });
}

fn bench_snapshot_10k(c: &mut Criterion) {
    let rt = rt();
    let dir = TempDir::new().expect("tempdir");
    let snapshot_dir = TempDir::new().expect("snapshot-dir");
    let db_path = dir.path().join("snapshot_10k.db");
    let engine = rt.block_on(make_engine_with_paths(&db_path, Some(snapshot_dir.path())));
    seed_records(&rt, &engine, 10_000);

    c.bench_function("bench_snapshot_10k", |b| {
        b.to_async(&rt).iter(|| engine.snapshot());
    });
}

fn bench_concurrent_write_4(c: &mut Criterion) {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .expect("runtime");

    let dir = TempDir::new().expect("tempdir");
    let db_path = dir.path().join("concurrent_4.db");
    let engine = Arc::new(rt.block_on(async {
        let cfg = ClawConfig::builder()
            .db_path(&db_path)
            .max_connections(8)
            .build()
            .expect("config");
        ClawEngine::open(cfg).await.expect("engine")
    }));

    c.bench_function("bench_concurrent_write_4", |b| {
        b.to_async(&rt).iter(|| {
            let engine = Arc::clone(&engine);
            async move {
                let mut handles = Vec::new();
                for writer in 0..4 {
                    let engine = Arc::clone(&engine);
                    handles.push(tokio::spawn(async move {
                        for i in 0..250 {
                            let idx = writer * 10_000 + i;
                            let record = make_record(idx, vec!["concurrent".to_string()]);
                            engine.insert_memory(&record).await.expect("insert");
                        }
                    }));
                }
                for handle in handles {
                    handle.await.expect("task");
                }
            }
        });
    });
}

criterion_group!(
    benches,
    bench_fts_search_1k,
    bench_fts_search_10k,
    bench_fts_search_100k,
    bench_tag_search_10k,
    bench_cache_hit,
    bench_cache_miss,
    bench_snapshot_10k,
    bench_concurrent_write_4
);
criterion_main!(benches);
