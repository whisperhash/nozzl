//! The `chunk_buffer_bytes` gauge: heap held by the archive's in-memory chunk
//! buffers, per archived kind.
//!
//! Each writer task reports its own buffer's size through a
//! [`ChunkBufferHandle`], one relaxed atomic store per report. The per-kind
//! sum is re-derived every time the registry is gathered, never accumulated:
//! a writer that exits, by any path, stops counting once its handle is
//! dropped, so the gauge cannot drift from the buffers it describes.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};

use prometheus::core::{Collector, Desc};
use prometheus::proto::MetricFamily;
use prometheus::{GaugeVec, Opts};

/// The metric's name, as exposed on `/metrics`.
pub(crate) const NAME: &str = "chunk_buffer_bytes";

const HELP: &str = "Heap allocated by the in-memory chunk buffers of each archived kind, summed over the kind's writers (one per pubkey shard) when /metrics is read. Each writer rolls its buffer into a Parquet chunk once its own share reaches `chunk_max_size_bytes`. Covers the buffers only: not events queued for a writer, the writer's set of buffered event ids, the copies a flush makes while encoding, the relay pool's dedup cache, or memory the allocator keeps after a free. A kind's series appears once one of its writers is running and reads 0 while its buffers are empty.";

/// The `chunk_buffer_bytes{class, kind, slug}` gauge.
///
/// Register it with a [`prometheus::Registry`] like any collector (cloning
/// shares the same state), then give each writer a handle from
/// [`Self::register_writer`].
#[derive(Clone, Debug)]
pub struct ChunkBufferBytes {
    inner: Arc<Inner>,
}

#[derive(Debug)]
struct Inner {
    /// Unregistered template carrying the name, help and label names; every
    /// gather resets it and refills it from the live writers.
    gauge: GaugeVec,
    writers: Mutex<Vec<Writer>>,
}

#[derive(Debug)]
struct Writer {
    /// `[class, kind, slug]`.
    labels: [String; 3],
    bytes: Weak<AtomicU64>,
}

/// One writer's share of [`ChunkBufferBytes`]. Dropping it removes the share.
#[derive(Debug)]
pub struct ChunkBufferHandle {
    bytes: Arc<AtomicU64>,
}

impl ChunkBufferHandle {
    /// Report the writer's current buffer size, in bytes.
    pub fn set(&self, bytes: usize) {
        self.bytes
            .store(u64::try_from(bytes).unwrap_or(u64::MAX), Ordering::Relaxed);
    }
}

impl ChunkBufferBytes {
    pub(crate) fn new() -> prometheus::Result<Self> {
        let gauge = GaugeVec::new(Opts::new(NAME, HELP), &["class", "kind", "slug"])?;
        Ok(Self {
            inner: Arc::new(Inner {
                gauge,
                writers: Mutex::new(Vec::new()),
            }),
        })
    }

    /// Start counting one writer's buffer under `(class, kind, slug)`. The
    /// writer reports through the returned handle and stops counting when the
    /// handle is dropped.
    #[must_use]
    pub fn register_writer(&self, class: &str, kind: &str, slug: &str) -> ChunkBufferHandle {
        let bytes = Arc::new(AtomicU64::new(0));
        let mut writers = self
            .inner
            .writers
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        writers.retain(|w| w.bytes.strong_count() > 0);
        writers.push(Writer {
            labels: [class.to_owned(), kind.to_owned(), slug.to_owned()],
            bytes: Arc::downgrade(&bytes),
        });
        ChunkBufferHandle { bytes }
    }
}

impl Collector for ChunkBufferBytes {
    fn desc(&self) -> Vec<&Desc> {
        self.inner.gauge.desc()
    }

    fn collect(&self) -> Vec<MetricFamily> {
        // The lock is held across the reset and refill of the shared template,
        // so two concurrent gathers cannot interleave and publish a partial sum.
        let mut writers = self
            .inner
            .writers
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        writers.retain(|w| w.bytes.strong_count() > 0);
        let mut sums: BTreeMap<&[String; 3], u64> = BTreeMap::new();
        for writer in writers.iter() {
            if let Some(bytes) = writer.bytes.upgrade() {
                let sum = sums.entry(&writer.labels).or_insert(0);
                *sum = sum.saturating_add(bytes.load(Ordering::Relaxed));
            }
        }
        self.inner.gauge.reset();
        for ([class, kind, slug], sum) in sums {
            // A gauge is an f64; byte totals are exact up to 2^53.
            #[allow(clippy::cast_precision_loss)]
            self.inner
                .gauge
                .with_label_values(&[class.as_str(), kind.as_str(), slug.as_str()])
                .set(sum as f64);
        }
        self.inner.gauge.collect()
    }
}

#[cfg(test)]
#[allow(clippy::float_cmp)] // every gauge value here is a whole number, exact in an f64
mod tests {
    use super::*;
    use prometheus::Registry;

    /// `(labels, value)` of every `chunk_buffer_bytes` series in a gather.
    fn read(registry: &Registry) -> Vec<(Vec<String>, f64)> {
        let mut out: Vec<(Vec<String>, f64)> = registry
            .gather()
            .iter()
            .filter(|mf| mf.name() == NAME)
            .flat_map(|mf| mf.get_metric().to_vec())
            .map(|m| {
                let labels = m.get_label().iter().map(|l| l.value().to_owned()).collect();
                (labels, m.get_gauge().value())
            })
            .collect();
        out.sort_by(|a, b| a.0.cmp(&b.0));
        out
    }

    fn registered() -> (Registry, ChunkBufferBytes) {
        let registry = Registry::new();
        let gauge = ChunkBufferBytes::new().unwrap();
        registry.register(Box::new(gauge.clone())).unwrap();
        (registry, gauge)
    }

    fn labels(class: &str, kind: &str, slug: &str) -> Vec<String> {
        vec![class.to_owned(), kind.to_owned(), slug.to_owned()]
    }

    #[test]
    fn sums_the_writers_of_one_kind() {
        let (registry, gauge) = registered();
        let a = gauge.register_writer("replaceable", "3", "follow-lists");
        let b = gauge.register_writer("replaceable", "3", "follow-lists");
        a.set(1_000);
        b.set(234);
        assert_eq!(
            read(&registry),
            vec![(labels("replaceable", "3", "follow-lists"), 1_234.0)]
        );
    }

    #[test]
    fn keeps_kinds_apart() {
        let (registry, gauge) = registered();
        let a = gauge.register_writer("replaceable", "0", "profile-metadata");
        let b = gauge.register_writer("regular", "1", "posts");
        a.set(5);
        b.set(7);
        assert_eq!(
            read(&registry),
            vec![
                (labels("regular", "1", "posts"), 7.0),
                (labels("replaceable", "0", "profile-metadata"), 5.0),
            ]
        );
    }

    #[test]
    fn reads_the_latest_report_not_a_running_total() {
        let (registry, gauge) = registered();
        let a = gauge.register_writer("regular", "1", "posts");
        a.set(10_000);
        assert_eq!(read(&registry)[0].1, 10_000.0);
        a.set(0);
        assert_eq!(read(&registry)[0].1, 0.0, "a flushed buffer must read 0");
    }

    #[test]
    fn a_dropped_writer_stops_counting() {
        let (registry, gauge) = registered();
        let a = gauge.register_writer("regular", "1", "posts");
        let b = gauge.register_writer("regular", "1", "posts");
        a.set(100);
        b.set(50);
        drop(a);
        assert_eq!(
            read(&registry),
            vec![(labels("regular", "1", "posts"), 50.0)]
        );
        drop(b);
        assert!(
            read(&registry).is_empty(),
            "a kind with no running writer must have no series, not a stale value"
        );
    }

    #[test]
    fn a_registered_writer_reads_a_real_zero() {
        let (registry, gauge) = registered();
        let _a = gauge.register_writer("addressable", "30063", "zapstore-app-releases");
        assert_eq!(
            read(&registry),
            vec![(labels("addressable", "30063", "zapstore-app-releases"), 0.0)]
        );
    }

    #[test]
    fn dead_writers_are_pruned_on_register() {
        let (_registry, gauge) = registered();
        for _ in 0..100 {
            drop(gauge.register_writer("regular", "1", "posts"));
        }
        let _live = gauge.register_writer("regular", "1", "posts");
        assert_eq!(gauge.inner.writers.lock().unwrap().len(), 1);
    }

    #[test]
    fn sums_beyond_u32_bytes() {
        let (registry, gauge) = registered();
        let a = gauge.register_writer("regular", "1", "posts");
        let b = gauge.register_writer("regular", "1", "posts");
        a.set(3 << 30);
        b.set(3 << 30);
        assert_eq!(read(&registry)[0].1, 6_442_450_944.0);
    }
}
