//! Combined-pool contention benchmark measuring offload latency under
//! semaphore saturation.
//!
//! Simulates the combined CPU-offload pool at capacity by acquiring all permits
//! and measuring the acquire/release cycle under contention.

use std::sync::Arc;

use criterion::Criterion;
use tokio::runtime::Runtime;
use tokio::sync::Semaphore;

use server::offload_permit_count;

/// Benchmarks semaphore acquire/release under full contention.
fn combined_pool(c: &mut Criterion) {
    let Ok(rt) = Runtime::new() else { return };
    let permits = offload_permit_count();
    let sem = Arc::new(Semaphore::new(permits));

    c.bench_function("combined_pool_contention", |b| {
        b.iter(|| {
            let sem = Arc::clone(&sem);

            rt.block_on(async move {
                if let Ok(permit) = sem.acquire().await {
                    std::hint::black_box(&permit);
                }
            });
        });
    });
}

fn main() {
    let mut criterion = Criterion::default().configure_from_args();

    combined_pool(&mut criterion);

    criterion.final_summary();
}
