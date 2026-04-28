//! Criterion benchmarks for claw-core.

use std::sync::Arc;

use claw_core::{ClawConfig, ClawEngine, MemoryRecord, MemoryType};
use criterion::{criterion_group, criterion_main, Criterion};
use tempfile::TempDir;
use tokio::runtime::Runtime;

fn make_rt() -> Runtime {
    tokio::runtime::Runtime::new().expect("runtime")
}

fn make_engine_sync(dir: &TempDir) -> ClawEngine {
    let rt = make_rt();
    let config = ClawConfig::builder()
        .db_path(dir.path().join("bench.db"))
        .cache_size_mb(64)
        .build()
        .expect("config");
    rt.block_on(ClawEngine::open(config)).expect("engine")
}

// ── bench_insert_memory ───────────────────────────────────────────────────────

fn bench_insert_memory(c: &mut Criterion) {
    let dir = TempDir::new().expect("tempdir");
    let engine = Arc::new(make_engine_sync(&dir));
    let rt = make_rt();

    let mut group = c.benchmark_group("inserts");
    group.sample_size(50);

    group.bench_function("bench_insert_memory_1000", |b| {
        b.iter(|| {
            rt.block_on(async {
                for _ in 0..1000 {
                    let r = MemoryRecord::new(
                        "benchmark content payload",
                        MemoryType::Semantic,
                        vec!["bench".to_string()],
                        None,
                    );
                    engine.insert_memory(&r).await.expect("insert");
                }
            });
        });
    });

    group.finish();
}

// ── bench_get_memory_cached ───────────────────────────────────────────────────

fn bench_get_memory_cached(c: &mut Criterion) {
    let dir = TempDir::new().expect("tempdir");
    let engine = Arc::new(make_engine_sync(&dir));
    let rt = make_rt();

    let record = MemoryRecord::new("cached content", MemoryType::Semantic, vec![], None);
    let id = rt
        .block_on(engine.insert_memory(&record))
        .expect("insert");
    rt.block_on(engine.get_memory(id)).expect("warm cache");

    let mut group = c.benchmark_group("reads");
    group.sample_size(50);

    group.bench_function("bench_get_memory_cached_1000", |b| {
        b.iter(|| {
            rt.block_on(async {
                for _ in 0..1000 {
                    engine.get_memory(id).await.expect("get");
                }
            });
        });
    });

    group.finish();
}

// ── bench_get_memory_cold ─────────────────────────────────────────────────────

fn bench_get_memory_cold(c: &mut Criterion) {
    let dir = TempDir::new().expect("tempdir");
    let engine = Arc::new(make_engine_sync(&dir));
    let rt = make_rt();

    let ids: Vec<uuid::Uuid> = rt.block_on(async {
        let mut ids = Vec::with_capacity(1000);
        for i in 0..1000 {
            let r = MemoryRecord::new(
                format!("cold content {i}"),
                MemoryType::Semantic,
                vec![],
                None,
            );
            let id = engine.insert_memory(&r).await.expect("insert");
            ids.push(id);
        }
        ids
    });

    let mut group = c.benchmark_group("reads");
    group.sample_size(50);

    let mut idx = 0usize;
    group.bench_function("bench_get_memory_cold", |b| {
        b.iter(|| {
            let id = ids[idx % ids.len()];
            idx += 1;
            rt.block_on(engine.get_memory(id)).expect("get");
        });
    });

    group.finish();
}

// ── bench_search_by_tag ───────────────────────────────────────────────────────

fn bench_search_by_tag(c: &mut Criterion) {
    let dir = TempDir::new().expect("tempdir");
    let engine = Arc::new(make_engine_sync(&dir));
    let rt = make_rt();

    rt.block_on(async {
        for i in 0..10_000 {
            let tags = if i % 2 == 0 {
                vec!["even".to_string()]
            } else {
                vec!["odd".to_string()]
            };
            let r =
                MemoryRecord::new(format!("record {i}"), MemoryType::Semantic, tags, None);
            engine.insert_memory(&r).await.expect("insert");
        }
    });

    let mut group = c.benchmark_group("search");
    group.sample_size(50);

    group.bench_function("bench_search_by_tag_10k", |b| {
        b.iter(|| {
            rt.block_on(engine.search_by_tag("even")).expect("search");
        });
    });

    group.finish();
}

// ── bench_fts_search ─────────────────────────────────────────────────────────

fn bench_fts_search(c: &mut Criterion) {
    let dir = TempDir::new().expect("tempdir");
    let engine = Arc::new(make_engine_sync(&dir));
    let rt = make_rt();

    rt.block_on(async {
        for i in 0..10_000 {
            let content = match i % 3 {
                0 => format!("alpha beta gamma {i}"),
                1 => format!("delta epsilon zeta {i}"),
                _ => format!("alpha delta kappa {i}"),
            };
            let r = MemoryRecord::new(content, MemoryType::Semantic, vec![], None);
            engine.insert_memory(&r).await.expect("insert");
        }
    });

    let mut group = c.benchmark_group("search");
    group.sample_size(50);

    group.bench_function("bench_fts_search_10k", |b| {
        b.iter(|| {
            rt.block_on(engine.fts_search("alpha")).expect("fts");
        });
    });

    group.finish();
}

// ── bench_transaction_commit ─────────────────────────────────────────────────

fn bench_transaction_commit(c: &mut Criterion) {
    let dir = TempDir::new().expect("tempdir");
    let engine = Arc::new(make_engine_sync(&dir));
    let rt = make_rt();

    let mut group = c.benchmark_group("inserts");
    group.sample_size(50);

    group.bench_function("bench_transaction_commit_10", |b| {
        b.iter(|| {
            rt.block_on(async {
                let mut tx = engine.transaction().await.expect("begin");
                for _ in 0..10 {
                    let r = MemoryRecord::new(
                        "tx bench",
                        MemoryType::Semantic,
                        vec![],
                        None,
                    );
                    tx.insert_memory(&r).await.expect("insert");
                }
                tx.commit().await.expect("commit");
            });
        });
    });

    group.finish();
}

// ── bench_list_memories_1k ───────────────────────────────────────────────────

fn bench_list_memories_1k(c: &mut Criterion) {
    let dir = TempDir::new().expect("tempdir");
    let engine = Arc::new(make_engine_sync(&dir));
    let rt = make_rt();

    rt.block_on(async {
        for i in 0..1000 {
            let r = MemoryRecord::new(
                format!("list bench {i}"),
                MemoryType::Semantic,
                vec![],
                None,
            );
            engine.insert_memory(&r).await.expect("insert");
        }
    });

    let mut group = c.benchmark_group("reads");
    group.sample_size(50);

    group.bench_function("bench_list_memories_1k", |b| {
        b.iter(|| {
            rt.block_on(engine.list_memories(None)).expect("list");
        });
    });

    group.finish();
}

// ── bench_expire_ttl_10k ─────────────────────────────────────────────────────

fn bench_expire_ttl_10k(c: &mut Criterion) {
    let rt = make_rt();

    let mut group = c.benchmark_group("expire");
    group.sample_size(50);

    group.bench_function("bench_expire_ttl_scan_10k", |b| {
        b.iter_with_setup(
            || {
                let dir = TempDir::new().expect("tempdir");
                let engine = make_engine_sync(&dir);
                rt.block_on(async {
                    for i in 0..10_000usize {
                        // 10% have ttl=0 (immediately expired)
                        let ttl = if i % 10 == 0 { Some(0u64) } else { None };
                        let r = MemoryRecord::new(
                            format!("ttl bench {i}"),
                            MemoryType::Working,
                            vec![],
                            ttl,
                        );
                        engine.insert_memory(&r).await.expect("insert");
                    }
                });
                (engine, dir)
            },
            |(engine, _dir)| {
                rt.block_on(engine.expire_ttl_memories()).expect("expire");
            },
        );
    });

    group.finish();
}

criterion_group!(
    benches,
    bench_insert_memory,
    bench_get_memory_cached,
    bench_get_memory_cold,
    bench_search_by_tag,
    bench_fts_search,
    bench_transaction_commit,
    bench_list_memories_1k,
    bench_expire_ttl_10k,
);
criterion_main!(benches);
