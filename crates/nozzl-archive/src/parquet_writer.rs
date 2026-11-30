//! Columnar buffer and Parquet serializer for chunked event storage.
//!
//! Event flow inside a writer task:
//!
//! ```text
//! nostr::Event -> ChunkBuilder::push() -> flat column buffers
//!                                              |
//!                                 roll trigger |
//!                                              v
//!                                 ChunkBuilder::serialize()
//!                                   |- copy the buffers into a RecordBatch
//!                                   |- sort by (pubkey ASC, created_at DESC)
//!                                   |- encode with parquet::arrow::ArrowWriter
//!                                   |    (zstd, bloom filters on id + pubkey,
//!                                   |    sorting-columns metadata)
//!                                   '-> Parquet bytes
//! ```
//!
//! The schema is universal across event kinds. `d_tag` holds
//! `Tags::identifier()`: the value of the event's first `d` tag when that tag
//! has exactly two elements, NULL otherwise. See `docs/design.md`.

use std::mem::size_of;
use std::sync::Arc;

use arrow::array::{ArrayRef, Int32Array, Int64Array, ListArray, RecordBatch, StringArray};
use arrow::buffer::{Buffer, NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow::compute::{lexsort_to_indices, take, SortColumn, SortOptions};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::error::ArrowError;
use nostr::Event;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::errors::ParquetError;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::format::SortingColumn;
use parquet::schema::types::ColumnPath;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum ChunkSerializeError {
    #[error("arrow error: {0}")]
    Arrow(#[from] ArrowError),
    #[error("parquet error: {0}")]
    Parquet(#[from] ParquetError),
}

/// Buffers below this many bytes double when they grow; larger ones grow by a
/// quarter. Once a buffer holds more than twice this, it allocates at most a
/// quarter more than it holds.
const GROWTH_DOUBLING_LIMIT: usize = 1024 * 1024;

/// The capacity, in elements, a buffer gets on its first growth.
const GROWTH_FIRST_ELEMENTS: usize = 16;

/// Builder that accumulates events into flat column buffers, ready to be
/// serialized to a Parquet chunk on roll.
///
/// Every column is held the way Arrow lays it out, so a buffer costs about
/// what its data does:
/// - a string column is one byte buffer holding every value back to back,
///   plus an `i32` offset per value ([`Utf8Column`]);
/// - tags use the same layout: every tag string of every event in one string
///   column, then `i32` offsets delimiting each tag's strings and each
///   event's tags, which are exactly the three levels of the chunk's
///   `List<List<Utf8>>` `tags` column;
/// - integer columns are plain vectors.
///
/// Holding each value as its own heap allocation instead would cost several
/// times the data: a follow list's `["p", <64 hex chars>]` tag is 65 bytes of
/// strings, and three allocations.
///
/// Buffers grow by doubling while small and by a quarter once they pass
/// [`GROWTH_DOUBLING_LIMIT`]. [`Self::allocated_bytes`] is the sum of their
/// capacities, and it is what the writer's size roll and the
/// `chunk_buffer_bytes` metric read.
///
/// `ingested_at` is taken at receipt and stored alongside the event so replays
/// from WAL preserve the original observation time, decoupled from
/// `created_at` (author-claimed).
#[derive(Default)]
pub struct ChunkBuilder {
    ids: Utf8Column,
    pubkeys: Utf8Column,
    kinds: Vec<i32>,
    created_at: Vec<i64>,
    contents: Utf8Column,
    /// Every tag string of every buffered event, in order.
    tag_strings: Utf8Column,
    /// Tag `j` is strings `tag_offsets[j]..tag_offsets[j + 1]` of
    /// `tag_strings`. Empty until the first event, then one longer than the
    /// number of tags.
    tag_offsets: Vec<i32>,
    /// Event `i` has tags `event_tag_offsets[i]..event_tag_offsets[i + 1]`.
    /// Empty until the first event, then one longer than the number of events.
    event_tag_offsets: Vec<i32>,
    sigs: Utf8Column,
    /// An empty string where the event has no `d_tag`; `d_tag_present` says
    /// which rows are NULL.
    d_tags: Utf8Column,
    d_tag_present: Vec<bool>,
    ingested_at: Vec<i64>,
}

impl ChunkBuilder {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Push one event. `ingested_at` is the writer's wall-clock at receipt.
    ///
    /// # Panics
    ///
    /// If a column would pass Arrow's 2 GiB offset range (see
    /// [`arrow_offset`]).
    pub fn push(&mut self, event: &Event, ingested_at: u64) {
        self.ids.push(&event.id.to_hex());
        self.pubkeys.push(&event.pubkey.to_hex());
        push_grown(&mut self.kinds, i32::from(event.kind.as_u16()));
        push_grown(
            &mut self.created_at,
            i64::try_from(event.created_at.as_secs()).unwrap_or(i64::MAX),
        );
        self.contents.push(&event.content);

        if self.event_tag_offsets.is_empty() {
            push_grown(&mut self.event_tag_offsets, 0);
            push_grown(&mut self.tag_offsets, 0);
        }
        for tag in event.tags.iter() {
            for value in tag.as_slice() {
                self.tag_strings.push(value);
            }
            push_grown(&mut self.tag_offsets, arrow_offset(self.tag_strings.len()));
        }
        push_grown(
            &mut self.event_tag_offsets,
            arrow_offset(self.tag_offsets.len() - 1),
        );

        self.sigs.push(&event.sig.to_string());
        let d_tag = event.tags.identifier();
        self.d_tags.push(d_tag.unwrap_or(""));
        push_grown(&mut self.d_tag_present, d_tag.is_some());
        push_grown(
            &mut self.ingested_at,
            i64::try_from(ingested_at).unwrap_or(i64::MAX),
        );
    }

    #[must_use]
    pub fn row_count(&self) -> usize {
        self.kinds.len()
    }

    /// Bytes of heap this builder holds: the sum of its buffers' capacities.
    /// The allocator may round each allocation up by a few bytes; nothing
    /// else is left out. The writer rolls a chunk once this reaches
    /// `chunk_max_size_bytes`.
    #[must_use]
    pub fn allocated_bytes(&self) -> usize {
        self.ids.allocated_bytes()
            + self.pubkeys.allocated_bytes()
            + allocated(&self.kinds)
            + allocated(&self.created_at)
            + self.contents.allocated_bytes()
            + self.tag_strings.allocated_bytes()
            + allocated(&self.tag_offsets)
            + allocated(&self.event_tag_offsets)
            + self.sigs.allocated_bytes()
            + self.d_tags.allocated_bytes()
            + allocated(&self.d_tag_present)
            + allocated(&self.ingested_at)
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.kinds.is_empty()
    }

    /// Sort the buffered rows by `(pubkey ASC, created_at DESC)`, encode to
    /// Parquet, and return the bytes. Borrows the builder so a failed
    /// serialize/PUT in the writer task can retry against the same in-memory
    /// rows on the next roll trigger.
    pub fn serialize(&self, zstd_level: i32) -> Result<Vec<u8>, ChunkSerializeError> {
        let batch = self.to_record_batch()?;
        let sorted = sort_batch(&batch)?;
        encode_parquet(&sorted, zstd_level)
    }

    /// Build a `RecordBatch` from the buffered rows in arrival order. Public
    /// for tests; production path goes through `serialize()`. Borrows the
    /// builder: the Arrow arrays get copies of the buffers, so the builder
    /// stays intact for a retry.
    pub fn to_record_batch(&self) -> Result<RecordBatch, ChunkSerializeError> {
        let d_tag_nulls = if self.d_tag_present.iter().all(|&present| present) {
            None
        } else {
            Some(NullBuffer::from(self.d_tag_present.as_slice()))
        };
        let tags = ListArray::try_new(
            tag_field(),
            offset_buffer(&self.event_tag_offsets),
            Arc::new(ListArray::try_new(
                tag_string_field(),
                offset_buffer(&self.tag_offsets),
                Arc::new(self.tag_strings.to_array(None)?),
                None,
            )?),
            None,
        )?;

        let batch = RecordBatch::try_new(
            nozzl_schema(),
            vec![
                Arc::new(self.ids.to_array(None)?),
                Arc::new(self.pubkeys.to_array(None)?),
                Arc::new(Int32Array::from(self.kinds.clone())),
                Arc::new(Int64Array::from(self.created_at.clone())),
                Arc::new(self.contents.to_array(None)?),
                Arc::new(tags),
                Arc::new(self.sigs.to_array(None)?),
                Arc::new(self.d_tags.to_array(d_tag_nulls)?),
                Arc::new(Int64Array::from(self.ingested_at.clone())),
            ],
        )?;
        Ok(batch)
    }
}

/// A string column as Arrow lays it out: every value's bytes back to back in
/// `values`, value `i` being `values[offsets[i]..offsets[i + 1]]`. `offsets`
/// stays empty until the first value, so an idle builder allocates nothing.
#[derive(Default)]
struct Utf8Column {
    offsets: Vec<i32>,
    values: Vec<u8>,
}

impl Utf8Column {
    fn push(&mut self, value: &str) {
        if self.offsets.is_empty() {
            push_grown(&mut self.offsets, 0);
        }
        grow_for(&mut self.values, value.len());
        self.values.extend_from_slice(value.as_bytes());
        push_grown(&mut self.offsets, arrow_offset(self.values.len()));
    }

    /// Number of values.
    fn len(&self) -> usize {
        self.offsets.len().saturating_sub(1)
    }

    fn allocated_bytes(&self) -> usize {
        allocated(&self.offsets) + allocated(&self.values)
    }

    /// Copy the column into an Arrow array. The copy validates the offsets
    /// and the UTF-8, both correct by construction.
    fn to_array(&self, nulls: Option<NullBuffer>) -> Result<StringArray, ArrowError> {
        StringArray::try_new(
            offset_buffer(&self.offsets),
            Buffer::from_slice_ref(&self.values),
            nulls,
        )
    }
}

/// Make room for `additional` more elements: double while the buffer is under
/// [`GROWTH_DOUBLING_LIMIT`] bytes, then grow by a quarter, and never by less
/// than what is needed. `Vec`'s own growth doubles at every size, which would
/// leave a large buffer up to half empty.
fn grow_for<T>(buffer: &mut Vec<T>, additional: usize) {
    let needed = buffer
        .len()
        .checked_add(additional)
        .expect("chunk buffer length overflows usize");
    let capacity = buffer.capacity();
    if needed <= capacity {
        return;
    }
    let step = if capacity.saturating_mul(size_of::<T>()) < GROWTH_DOUBLING_LIMIT {
        capacity.max(GROWTH_FIRST_ELEMENTS)
    } else {
        capacity / 4
    };
    let target = capacity.saturating_add(step).max(needed);
    buffer.reserve_exact(target - buffer.len());
}

fn push_grown<T>(buffer: &mut Vec<T>, value: T) {
    grow_for(buffer, 1);
    buffer.push(value);
}

/// Bytes of heap a buffer holds.
fn allocated<T>(buffer: &Vec<T>) -> usize {
    buffer.capacity() * size_of::<T>()
}

/// An Arrow offset. `Utf8` and `List` offsets are `i32`, so no column can
/// pass 2 GiB. A writer rolls long before that while its flushes succeed; if
/// they keep failing, its buffer keeps growing and the push that would cross
/// the limit panics, where building the Arrow arrays at flush time would
/// otherwise fail.
fn arrow_offset(n: usize) -> i32 {
    i32::try_from(n).expect("chunk buffer column exceeds Arrow's 2 GiB offset range")
}

/// An `OffsetBuffer` copied from a builder's offsets; `[0]` while they are
/// still empty.
fn offset_buffer(offsets: &[i32]) -> OffsetBuffer<i32> {
    if offsets.is_empty() {
        OffsetBuffer::new_empty()
    } else {
        OffsetBuffer::new(ScalarBuffer::from(offsets.to_vec()))
    }
}

/// One tag string: the item of a tag's list.
fn tag_string_field() -> Arc<Field> {
    Arc::new(Field::new("item", DataType::Utf8, false))
}

/// One tag, a list of strings: the item of an event's `tags` list.
fn tag_field() -> Arc<Field> {
    Arc::new(Field::new(
        "item",
        DataType::List(tag_string_field()),
        false,
    ))
}

/// The Arrow schema used for every Parquet chunk. One schema across all event
/// kinds; kind-specific structure lives inside `content` and `tags`.
#[must_use]
pub fn nozzl_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("pubkey", DataType::Utf8, false),
        Field::new("kind", DataType::Int32, false),
        Field::new("created_at", DataType::Int64, false),
        Field::new("content", DataType::Utf8, false),
        Field::new("tags", DataType::List(tag_field()), false),
        Field::new("sig", DataType::Utf8, false),
        Field::new("d_tag", DataType::Utf8, true),
        Field::new("ingested_at", DataType::Int64, false),
    ]))
}

/// Sort a `RecordBatch` by `(pubkey ASC, created_at DESC)`. The sort is not
/// stable: rows that tie on both keys come out in an order fixed by the input
/// order, not necessarily arrival order.
fn sort_batch(batch: &RecordBatch) -> Result<RecordBatch, ChunkSerializeError> {
    let pubkey = batch
        .column_by_name("pubkey")
        .expect("schema includes pubkey")
        .clone();
    let created_at = batch
        .column_by_name("created_at")
        .expect("schema includes created_at")
        .clone();

    let columns = vec![
        SortColumn {
            values: pubkey,
            options: Some(SortOptions {
                descending: false,
                nulls_first: false,
            }),
        },
        SortColumn {
            values: created_at,
            options: Some(SortOptions {
                descending: true,
                nulls_first: false,
            }),
        },
    ];
    let indices = lexsort_to_indices(&columns, None)?;

    let sorted_cols: Result<Vec<ArrayRef>, _> = batch
        .columns()
        .iter()
        .map(|c| take(c.as_ref(), &indices, None))
        .collect();
    let sorted_cols = sorted_cols?;
    Ok(RecordBatch::try_new(batch.schema(), sorted_cols)?)
}

/// Encode a `RecordBatch` to Parquet bytes with our standard properties at the
/// given ZSTD level. The level is validated to `1..=22` at config load
/// (`nozzl-config`); `try_new` falls back to the crate default only as defense
/// in depth if an out-of-range value ever reaches here. The level is lossless —
/// it changes on-disk size and encode CPU only, never the decoded rows.
fn encode_parquet(batch: &RecordBatch, zstd_level: i32) -> Result<Vec<u8>, ChunkSerializeError> {
    let compression =
        Compression::ZSTD(ZstdLevel::try_new(zstd_level).unwrap_or_else(|_| ZstdLevel::default()));
    let props = writer_props(batch.num_rows() as u64, compression, None);
    encode_with_props(batch, props)
}

/// Encode a `RecordBatch` to Parquet bytes with the given writer properties.
/// Split out from [`encode_parquet`] so the zstd-level / page-size bench can
/// drive the real writer with swept properties without duplicating the
/// schema/write/close plumbing.
fn encode_with_props(
    batch: &RecordBatch,
    props: WriterProperties,
) -> Result<Vec<u8>, ChunkSerializeError> {
    let mut buf: Vec<u8> = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut buf, batch.schema(), Some(props))?;
    writer.write(batch)?;
    writer.close()?;
    Ok(buf)
}

/// Build the standard chunk [`WriterProperties`], parameterized on the
/// compression codec and (optional) data-page size limit so the bench can
/// sweep them while reusing the exact production bloom / sort / statistics
/// setup. The bloom / sort / page-statistics configuration here is unchanged
/// from the previous inline construction; only the compression codec and the
/// optional data-page-size limit are now parameters. Production passes the
/// configured `parquet_zstd_level` (default 9) and `None` (parquet-rs default
/// 1 MiB data page) — so on-disk *structure* matches the old code, but the
/// compressed bytes differ because the level moved off the parquet-rs default
/// of 1.
fn writer_props(
    row_count: u64,
    compression: Compression,
    data_page_size_limit: Option<usize>,
) -> WriterProperties {
    // pubkey is column index 1, created_at is column index 3 in our schema.
    // Sorting columns metadata is informational; readers (DuckDB, etc) can
    // use it for further pruning.
    let sorting_columns = vec![
        SortingColumn::new(1, false, false),
        SortingColumn::new(3, true, false),
    ];

    // Bloom filter NDV must be set explicitly. The parquet-rs default is
    // 1,000,000 — at FPP=0.01 that produces a ~16 MiB Split Block Bloom
    // Filter per column per row group regardless of actual row count, which
    // utterly dominates file size for chunks that finish below the
    // configured row cap (e.g. on graceful shutdown). Size NDV from the
    // batch itself with a small floor; this gives blooms tight enough to
    // skip empty/tiny chunks cheaply while still covering full chunks.
    let ndv = row_count.max(BLOOM_NDV_FLOOR);

    // Bloom filters: enabled only on `id` and `pubkey` (the high-cardinality
    // columns that drive query pruning). We do NOT call
    // `set_bloom_filter_enabled(true)` because that would default-enable blooms
    // on every column — wasted bytes for low-cardinality columns like `kind`.
    let id_path = ColumnPath::from("id");
    let pubkey_path = ColumnPath::from("pubkey");
    let mut builder = WriterProperties::builder()
        .set_compression(compression)
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_column_bloom_filter_enabled(id_path.clone(), true)
        .set_column_bloom_filter_enabled(pubkey_path.clone(), true)
        .set_column_bloom_filter_fpp(id_path.clone(), BLOOM_FPP)
        .set_column_bloom_filter_fpp(pubkey_path.clone(), BLOOM_FPP)
        .set_column_bloom_filter_ndv(id_path, ndv)
        .set_column_bloom_filter_ndv(pubkey_path, ndv)
        .set_sorting_columns(Some(sorting_columns));
    if let Some(limit) = data_page_size_limit {
        builder = builder.set_data_page_size_limit(limit);
    }
    builder.build()
}

/// Bloom filter false-positive rate. 1% gives effective pruning on
/// high-cardinality lookups (id, pubkey) without dramatically inflating
/// filter size compared to the parquet-rs default of 5%.
const BLOOM_FPP: f64 = 0.01;

/// Lower bound on bloom filter NDV. Even a chunk of 1 row gets a bloom
/// sized for at least this many distinct values, which keeps the SBBF
/// useful and avoids degenerate single-block filters. At FPP=0.01,
/// NDV=1024 → ~1.5 KiB per column.
const BLOOM_NDV_FLOOR: u64 = 1024;

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Array;
    use nostr::{EventBuilder, Keys, Kind, Tag, Timestamp};
    use parquet::file::reader::{FileReader, SerializedFileReader};
    use std::fs::File;
    use tempfile::tempdir;

    fn make_addressable(d: &str) -> Event {
        let keys = Keys::generate();
        EventBuilder::new(Kind::from_u16(30063), "release notes")
            .tags(vec![
                Tag::identifier(d),
                Tag::custom(nostr::TagKind::Custom("title".into()), ["MyApp"]),
            ])
            .custom_created_at(Timestamp::from_secs(1_700_000_000))
            .sign_with_keys(&keys)
            .unwrap()
    }

    fn make_replaceable(content: &str, created_at: u64) -> Event {
        let keys = Keys::generate();
        EventBuilder::new(Kind::from_u16(0), content)
            .custom_created_at(Timestamp::from_secs(created_at))
            .sign_with_keys(&keys)
            .unwrap()
    }

    /// Faithful ZSTD-level / data-page-size bench against *real* on-disk chunks.
    ///
    /// Drives the actual production encoder (`writer_props` + `encode_with_props`)
    /// so the numbers reflect `parquet-rs`, not a different encoder (`duckdb`'s
    /// numbers don't capture our bloom filters or the 1 MiB default page split).
    /// Each candidate re-encodes every file 1:1 (same rows, same per-file bloom
    /// and footer overhead as production), so the sums are directly comparable
    /// to what the writer would have produced under the swept settings.
    ///
    /// Ignored by default (needs a real chunk dir). Run with:
    ///
    /// ```sh
    /// NOZZL_ZSTD_BENCH_DIR=/path/to/k=38422-routstr-analytics-snapshots \
    ///   cargo test -p nozzl-archive --release bench_zstd_levels -- --ignored --nocapture
    /// ```
    #[test]
    #[ignore = "needs a real chunk directory via NOZZL_ZSTD_BENCH_DIR"]
    #[allow(clippy::cast_precision_loss)] // ratio display only; precision loss irrelevant
    fn bench_zstd_levels() {
        use arrow::compute::concat_batches;
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

        // Recursively collect *.parquet under `dir`. Declared before any
        // statement to satisfy clippy::items_after_statements.
        fn collect(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
            for entry in std::fs::read_dir(dir).unwrap().flatten() {
                let p = entry.path();
                if p.is_dir() {
                    collect(&p, out);
                } else if p.extension().is_some_and(|e| e == "parquet") {
                    out.push(p);
                }
            }
        }
        const MIB: usize = 1024 * 1024;

        let dir = std::env::var("NOZZL_ZSTD_BENCH_DIR")
            .expect("set NOZZL_ZSTD_BENCH_DIR to a directory of real chunk .parquet files");
        let mut files = Vec::new();
        collect(std::path::Path::new(&dir), &mut files);
        files.sort();
        assert!(!files.is_empty(), "no .parquet files under {dir}");

        // Read each real file into one concatenated RecordBatch (one chunk =
        // one file = one row group in production), keeping its exact rows.
        let mut batches: Vec<RecordBatch> = Vec::with_capacity(files.len());
        let mut orig_on_disk: u64 = 0;
        let mut total_rows: usize = 0;
        for f in &files {
            orig_on_disk += std::fs::metadata(f).unwrap().len();
            let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(f).unwrap())
                .unwrap()
                .build()
                .unwrap();
            let parts: Vec<RecordBatch> = reader.map(Result::unwrap).collect();
            let schema = parts[0].schema();
            let batch = concat_batches(&schema, &parts).unwrap();
            total_rows += batch.num_rows();
            batches.push(batch);
        }

        // (label, compression, data_page_size_limit). `None` == parquet-rs
        // default 1 MiB page — i.e. exactly what production writes today.
        let candidates: &[(&str, Compression, Option<usize>)] = &[
            (
                "zstd=1   page=1MiB (PRODUCTION)",
                Compression::ZSTD(ZstdLevel::try_new(1).unwrap()),
                None,
            ),
            (
                "zstd=3   page=1MiB",
                Compression::ZSTD(ZstdLevel::try_new(3).unwrap()),
                None,
            ),
            (
                "zstd=9   page=1MiB",
                Compression::ZSTD(ZstdLevel::try_new(9).unwrap()),
                None,
            ),
            (
                "zstd=19  page=1MiB",
                Compression::ZSTD(ZstdLevel::try_new(19).unwrap()),
                None,
            ),
            (
                "zstd=3   page=64MiB",
                Compression::ZSTD(ZstdLevel::try_new(3).unwrap()),
                Some(64 * MIB),
            ),
            (
                "zstd=9   page=64MiB",
                Compression::ZSTD(ZstdLevel::try_new(9).unwrap()),
                Some(64 * MIB),
            ),
            (
                "zstd=19  page=64MiB",
                Compression::ZSTD(ZstdLevel::try_new(19).unwrap()),
                Some(64 * MIB),
            ),
        ];

        println!(
            "\nfiles={} rows={} orig_on_disk={} bytes",
            files.len(),
            total_rows,
            orig_on_disk
        );
        println!(
            "{:<34} {:>14} {:>10}",
            "candidate", "encoded_bytes", "vs_orig"
        );
        for (label, compression, page) in candidates {
            let mut sum: u64 = 0;
            for batch in &batches {
                let props = writer_props(batch.num_rows() as u64, *compression, *page);
                sum += encode_with_props(batch, props).unwrap().len() as u64;
            }
            println!(
                "{label:<34} {sum:>14} {:>9.2}x",
                orig_on_disk as f64 / sum as f64
            );
        }
    }

    #[test]
    fn schema_has_expected_columns() {
        let s = nozzl_schema();
        let names: Vec<&str> = s.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(
            names,
            vec![
                "id",
                "pubkey",
                "kind",
                "created_at",
                "content",
                "tags",
                "sig",
                "d_tag",
                "ingested_at"
            ]
        );
        // d_tag is the only nullable column.
        for (i, f) in s.fields().iter().enumerate() {
            let expected_nullable = f.name() == "d_tag";
            assert_eq!(
                f.is_nullable(),
                expected_nullable,
                "field {} at index {i} nullability",
                f.name()
            );
        }
    }

    #[test]
    fn roundtrip_record_batch_preserves_columns() {
        let mut b = ChunkBuilder::new();
        let e1 = make_replaceable("alice", 100);
        let e2 = make_addressable("myapp@1.0.0");
        b.push(&e1, 1_700_000_005);
        b.push(&e2, 1_700_000_006);

        let batch = b.to_record_batch().unwrap();
        assert_eq!(batch.num_rows(), 2);
        assert_eq!(batch.num_columns(), 9);

        let id_col = batch
            .column_by_name("id")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let pubkey_col = batch
            .column_by_name("pubkey")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let d_tag_col = batch
            .column_by_name("d_tag")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();

        assert_eq!(id_col.value(0), e1.id.to_hex());
        assert_eq!(id_col.value(1), e2.id.to_hex());
        assert_eq!(pubkey_col.value(0), e1.pubkey.to_hex());
        assert!(d_tag_col.is_null(0), "kind 0 has no d-tag");
        assert!(!d_tag_col.is_null(1));
        assert_eq!(d_tag_col.value(1), "myapp@1.0.0");
    }

    #[test]
    fn sort_orders_by_pubkey_asc_then_created_at_desc() {
        // We can't easily control pubkey ordering without crafting keys, so
        // we'll just verify the order is consistent with the rule.
        let mut b = ChunkBuilder::new();
        let mut events = Vec::new();
        for i in 0..5 {
            let e = make_replaceable(&format!("e{i}"), 1_000_000 + i * 100);
            events.push(e.clone());
            b.push(&e, 0);
        }
        let batch = b.to_record_batch().unwrap();
        let sorted = sort_batch(&batch).unwrap();

        let pubkey_col = sorted
            .column_by_name("pubkey")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let created_col = sorted
            .column_by_name("created_at")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();

        // Pubkeys must be non-decreasing.
        let mut prev: Option<&str> = None;
        for i in 0..sorted.num_rows() {
            let cur = pubkey_col.value(i);
            if let Some(p) = prev {
                assert!(p <= cur, "pubkeys not sorted: {p} vs {cur}");
            }
            prev = Some(cur);
        }

        // Within equal pubkeys (none here in practice with random keys, but
        // assert no obvious break): created_at must be non-increasing.
        for i in 1..sorted.num_rows() {
            if pubkey_col.value(i) == pubkey_col.value(i - 1) {
                assert!(
                    created_col.value(i) <= created_col.value(i - 1),
                    "created_at not desc within equal pubkey"
                );
            }
        }
    }

    #[test]
    fn parquet_roundtrip_via_file() {
        let mut b = ChunkBuilder::new();
        for i in 0..50 {
            b.push(&make_replaceable(&format!("e{i}"), 1_000_000 + i), 1_700_000_000 + i);
        }
        let bytes = b.serialize(9).unwrap();
        assert!(!bytes.is_empty());

        // Write to a temp file and read back.
        let dir = tempdir().unwrap();
        let path = dir.path().join("c.parquet");
        std::fs::write(&path, &bytes).unwrap();

        let file = File::open(&path).unwrap();
        let reader = SerializedFileReader::new(file).unwrap();
        let meta = reader.metadata();
        assert_eq!(meta.file_metadata().num_rows(), 50);
        assert_eq!(meta.num_row_groups(), 1);

        // Parquet schema should match what we declared.
        let parquet_schema = meta.file_metadata().schema_descr();
        let column_names: Vec<&str> = parquet_schema
            .columns()
            .iter()
            .map(|c| c.name())
            .collect();
        assert!(column_names.contains(&"id"));
        assert!(column_names.contains(&"pubkey"));
        assert!(column_names.contains(&"d_tag"));
    }

    #[test]
    fn bloom_filters_are_present_for_id_and_pubkey() {
        let mut b = ChunkBuilder::new();
        for i in 0..20 {
            b.push(&make_replaceable(&format!("e{i}"), 1_000_000 + i), i);
        }
        let bytes = b.serialize(9).unwrap();

        let dir = tempdir().unwrap();
        let path = dir.path().join("bloom.parquet");
        std::fs::write(&path, &bytes).unwrap();

        let file = File::open(&path).unwrap();
        let reader = SerializedFileReader::new(file).unwrap();
        let row_group = reader.get_row_group(0).unwrap();

        // For the columns we enabled, bloom filter offsets must be set in the
        // column chunk metadata. This is the per-row-group footer info.
        let parquet_schema = reader.metadata().file_metadata().schema_descr();
        let id_idx = parquet_schema
            .columns()
            .iter()
            .position(|c| c.name() == "id")
            .unwrap();
        let pubkey_idx = parquet_schema
            .columns()
            .iter()
            .position(|c| c.name() == "pubkey")
            .unwrap();

        let id_meta = row_group.metadata().column(id_idx);
        let pubkey_meta = row_group.metadata().column(pubkey_idx);

        assert!(
            id_meta.bloom_filter_offset().is_some(),
            "id column must have a bloom filter"
        );
        assert!(
            pubkey_meta.bloom_filter_offset().is_some(),
            "pubkey column must have a bloom filter"
        );
    }

    // ---- Compression-level correctness ------------------------------------
    //
    // A published chunk must decode back to exactly the rows that went in —
    // byte-for-byte, at every ZSTD level. ZSTD is lossless by construction, so
    // these tests are really a guard against the level/page wiring (or any
    // future encode change) ever corrupting, truncating, or dropping data, and
    // a standing proof that raising `parquet_zstd_level` changes only on-disk
    // size, never fidelity. We verify three ways per row: exact per-column
    // equality vs. the input, identical decoded data across all levels, and
    // semantic integrity (the decoded NIP-01 fields re-hash to the same `id`
    // and the signature still verifies).

    #[derive(Clone, PartialEq, Eq, Debug)]
    struct DecodedRow {
        id: String,
        pubkey: String,
        kind: i32,
        created_at: i64,
        content: String,
        tags: Vec<Vec<String>>,
        sig: String,
        d_tag: Option<String>,
        ingested_at: i64,
    }

    fn col_str<'a>(b: &'a RecordBatch, name: &str) -> &'a StringArray {
        b.column_by_name(name)
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
    }

    /// Decode one row's `LIST<LIST<STRING>>` tags cell back to `Vec<Vec<String>>`.
    fn decode_tags_row(col: &ListArray, i: usize) -> Vec<Vec<String>> {
        let inner_any = col.value(i);
        let inner = inner_any.as_any().downcast_ref::<ListArray>().unwrap();
        (0..inner.len())
            .map(|j| {
                let strs = inner.value(j);
                let sa = strs.as_any().downcast_ref::<StringArray>().unwrap();
                (0..sa.len()).map(|k| sa.value(k).to_string()).collect()
            })
            .collect()
    }

    /// Decode every row of a serialized Parquet chunk through the real
    /// parquet→arrow reader (the same path DuckDB/Athena/polars use).
    fn decode_chunk(data: &[u8]) -> Vec<DecodedRow> {
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::copy_from_slice(data))
            .unwrap()
            .build()
            .unwrap();
        let mut out = Vec::new();
        for batch in reader {
            let batch = batch.unwrap();
            let id = col_str(&batch, "id");
            let pubkey = col_str(&batch, "pubkey");
            let content = col_str(&batch, "content");
            let sig = col_str(&batch, "sig");
            let d_tag = col_str(&batch, "d_tag");
            let kind = batch
                .column_by_name("kind")
                .unwrap()
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            let created = batch
                .column_by_name("created_at")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let ingested = batch
                .column_by_name("ingested_at")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let tags = batch
                .column_by_name("tags")
                .unwrap()
                .as_any()
                .downcast_ref::<ListArray>()
                .unwrap();
            for i in 0..batch.num_rows() {
                out.push(DecodedRow {
                    id: id.value(i).to_string(),
                    pubkey: pubkey.value(i).to_string(),
                    kind: kind.value(i),
                    created_at: created.value(i),
                    content: content.value(i).to_string(),
                    tags: decode_tags_row(tags, i),
                    sig: sig.value(i).to_string(),
                    d_tag: (!d_tag.is_null(i)).then(|| d_tag.value(i).to_string()),
                    ingested_at: ingested.value(i),
                });
            }
        }
        out
    }

    /// The row we expect on disk for an event, mirroring `ChunkBuilder::push`.
    fn expected_row(ev: &Event, ingested_at: u64) -> DecodedRow {
        DecodedRow {
            id: ev.id.to_hex(),
            pubkey: ev.pubkey.to_hex(),
            kind: i32::from(ev.kind.as_u16()),
            created_at: i64::try_from(ev.created_at.as_secs()).unwrap_or(i64::MAX),
            content: ev.content.clone(),
            tags: ev.tags.iter().map(|t| t.as_slice().to_vec()).collect(),
            sig: ev.sig.to_string(),
            d_tag: ev.tags.identifier().map(str::to_owned),
            ingested_at: i64::try_from(ingested_at).unwrap_or(i64::MAX),
        }
    }

    /// Order-independent: chunks are sorted by `(pubkey, created_at DESC)` at
    /// write time, so compare as a multiset keyed by `(id, ingested_at)`.
    fn sort_rows(rows: &mut [DecodedRow]) {
        rows.sort_by(|a, b| {
            (&a.id, a.ingested_at, &a.content).cmp(&(&b.id, b.ingested_at, &b.content))
        });
    }

    /// Reconstruct a NIP-01 event from the decoded columns and confirm its
    /// `id` re-hashes and signature verifies — i.e. not one byte of the
    /// integrity-bearing fields (`pubkey` / `created_at` / `kind` / `tags` /
    /// `content`) drifted.
    fn reconstruct_and_verify(row: &DecodedRow) {
        use nostr::JsonUtil;
        let json = serde_json::json!({
            "id": row.id,
            "pubkey": row.pubkey,
            "created_at": row.created_at,
            "kind": row.kind,
            "tags": row.tags,
            "content": row.content,
            "sig": row.sig,
        });
        let ev =
            Event::from_json(json.to_string()).expect("decoded row must parse as a nostr event");
        ev.verify()
            .expect("decoded row must preserve id + signature integrity (no degradation)");
    }

    fn signed_with(keys: &Keys, kind: u16, content: &str, tags: Vec<Tag>, created: u64) -> Event {
        EventBuilder::new(Kind::from_u16(kind), content)
            .tags(tags)
            .custom_created_at(Timestamp::from_secs(created))
            .sign_with_keys(keys)
            .unwrap()
    }

    fn signed(kind: u16, content: &str, tags: Vec<Tag>, created: u64) -> Event {
        signed_with(&Keys::generate(), kind, content, tags, created)
    }

    /// A deliberately nasty cross-section: empty / unicode / emoji / embedded
    /// NUL & control-char content, large (200 KB) near-identical payloads under
    /// one pubkey (the `k=38422` redundancy + equal-pubkey sort path), absent
    /// vs. empty-string d-tags, and tags with empty values, multi-element
    /// e-tags, single-element markers, and emoji.
    fn corner_case_events() -> Vec<(Event, u64)> {
        const HEX: &str = "0000000000000000000000000000000000000000000000000000000000000001";
        let big = "A".repeat(200_000);
        let big_a = format!("{big}0");
        let big_b = format!("{big}1");
        let provider = Keys::generate();
        vec![
            (signed(0, "", vec![], 1_700_000_000), 10),
            (
                signed(
                    1,
                    "Ünîçödé 日本語 🤙🔥 \u{1F600} café",
                    vec![],
                    1_700_000_001,
                ),
                11,
            ),
            (
                signed(1, "a\nb\tc\r\"q\"\\z\u{0}end", vec![], 1_700_000_002),
                12,
            ),
            (signed(7, "🤙", vec![], 1_700_000_003), 13),
            (signed(1, "epoch", vec![], 0), 14),
            (signed(1, "far-future", vec![], 4_102_444_800), 15),
            (
                signed(
                    30063,
                    "release",
                    vec![
                        Tag::identifier("myapp@1.0.0"),
                        Tag::parse(["title", "My \"App\"\nv2"]).unwrap(),
                    ],
                    1_700_000_004,
                ),
                16,
            ),
            (
                signed(30063, "empty-d", vec![Tag::identifier("")], 1_700_000_005),
                17,
            ),
            (
                signed(
                    1,
                    "tagged",
                    vec![
                        Tag::parse(["e", HEX, "wss://relay.example", "root"]).unwrap(),
                        Tag::parse(["p", HEX]).unwrap(),
                        Tag::parse(["t", ""]).unwrap(),
                        Tag::parse(["-"]).unwrap(),
                        Tag::parse(["alt", "🤙 inside a tag"]).unwrap(),
                    ],
                    1_700_000_006,
                ),
                18,
            ),
            // Two versions of one addressable coordinate: same pubkey + d-tag,
            // ~99% identical 200 KB payloads, distinct created_at (and thus id).
            (
                signed_with(
                    &provider,
                    38422,
                    &big_a,
                    vec![Tag::identifier("p-x")],
                    1_700_000_100,
                ),
                19,
            ),
            (
                signed_with(
                    &provider,
                    38422,
                    &big_b,
                    vec![Tag::identifier("p-x")],
                    1_700_000_200,
                ),
                20,
            ),
        ]
    }

    #[test]
    fn compression_levels_are_lossless_over_corner_cases() {
        let events = corner_case_events();
        let mut expected: Vec<DecodedRow> =
            events.iter().map(|(e, i)| expected_row(e, *i)).collect();
        sort_rows(&mut expected);

        let mut prev: Option<Vec<DecodedRow>> = None;
        for level in [1, 3, 9, 19, 22] {
            let mut b = ChunkBuilder::new();
            for (e, ing) in &events {
                b.push(e, *ing);
            }
            let bytes = b.serialize(level).unwrap();
            let mut decoded = decode_chunk(&bytes);
            assert_eq!(
                decoded.len(),
                events.len(),
                "row count changed at zstd level {level}"
            );
            sort_rows(&mut decoded);
            assert_eq!(
                decoded, expected,
                "decoded rows differ from input at zstd level {level}"
            );
            for row in &decoded {
                reconstruct_and_verify(row);
            }
            if let Some(prev) = &prev {
                assert_eq!(
                    &decoded, prev,
                    "decoded data must be identical across zstd levels"
                );
            }
            prev = Some(decoded);
        }
    }

    #[test]
    fn duplicate_ids_both_survive_roundtrip() {
        // Re-archived event (issue #9): the same id arrives twice with distinct
        // ingested_at. The writer must keep both rows — dedup is a read-time
        // QUALIFY concern, not the writer's. Verify at a high level too.
        let e = make_replaceable("dup", 1_000);
        let mut b = ChunkBuilder::new();
        b.push(&e, 100);
        b.push(&e, 200);
        let decoded = decode_chunk(&b.serialize(19).unwrap());
        assert_eq!(decoded.len(), 2, "both re-archived rows must persist");
        assert!(decoded.iter().all(|r| r.id == e.id.to_hex()));
        let ings: std::collections::BTreeSet<i64> = decoded.iter().map(|r| r.ingested_at).collect();
        assert_eq!(ings, [100, 200].into_iter().collect());
    }

    #[test]
    fn large_redundant_payload_bytes_survive_intact() {
        // The k=38422 shape: a big, highly compressible payload must come back
        // byte-identical, not just "close", even at max compression.
        let content = format!("{}{}", "snapshot-".repeat(20_000), "🤙");
        let e = make_replaceable(&content, 1_700_000_000);
        let decoded = decode_chunk(&{
            let mut b = ChunkBuilder::new();
            b.push(&e, 1);
            b.serialize(22).unwrap()
        });
        assert_eq!(decoded.len(), 1);
        assert_eq!(decoded[0].content, content, "large payload must be exact");
        reconstruct_and_verify(&decoded[0]);
    }

    #[test]
    fn large_multi_page_chunk_is_lossless_across_levels() {
        // The corner-case tests all fit in a single small data page. This one
        // exercises the page-split regime a real backfill hits: a content
        // column whose uncompressed size far exceeds parquet-rs's 1 MiB default
        // data-page limit, so the writer emits MANY data pages within the row
        // group and ZSTD compresses each independently. A page-boundary encode
        // bug would surface here and nowhere else. ~12k rows × ~120 B content
        // ≈ 1.4 MiB content column. Keys are drawn from a small pool so pubkeys
        // repeat (equal-pubkey sort path) without paying 12k keygens.
        const N: usize = 12_000;
        let pool: Vec<Keys> = (0..8).map(|_| Keys::generate()).collect();
        let events: Vec<(Event, u64)> = (0..N)
            .map(|i| {
                let keys = &pool[i % pool.len()];
                let content = format!("event-{i:06}-{}", "padding-".repeat(12));
                let e = signed_with(&keys.clone(), 1, &content, vec![], 1_000_000 + i as u64);
                (e, 1_700_000_000 + i as u64)
            })
            .collect();
        let mut expected: Vec<DecodedRow> =
            events.iter().map(|(e, i)| expected_row(e, *i)).collect();
        sort_rows(&mut expected);

        let mut prev: Option<Vec<DecodedRow>> = None;
        for level in [1, 22] {
            let mut b = ChunkBuilder::new();
            for (e, ing) in &events {
                b.push(e, *ing);
            }
            let bytes = b.serialize(level).unwrap();
            let mut decoded = decode_chunk(&bytes);
            assert_eq!(decoded.len(), N, "row count changed at level {level}");
            sort_rows(&mut decoded);
            assert_eq!(decoded, expected, "page-split chunk lost data at level {level}");
            if let Some(prev) = &prev {
                assert_eq!(&decoded, prev, "page-split decode differs across levels");
            }
            prev = Some(decoded);
        }
        // Spot-check signature integrity on a sample (verifying all 12k Schnorr
        // sigs would dominate test time); exhaustive equality above already
        // proves every column round-tripped byte-for-byte.
        let sample = prev.unwrap();
        for row in sample.iter().step_by(N / 50) {
            reconstruct_and_verify(row);
        }
    }

    #[test]
    fn empty_builder_has_zero_rows() {
        let b = ChunkBuilder::new();
        assert!(b.is_empty());
        assert_eq!(b.row_count(), 0);
        assert_eq!(b.allocated_bytes(), 0, "an idle builder must hold no heap");
    }

    #[test]
    fn allocated_bytes_grows_with_pushes() {
        let mut b = ChunkBuilder::new();
        b.push(&make_replaceable("hello", 1), 0);
        let one = b.allocated_bytes();
        assert!(one > 0);
        for i in 0..100 {
            b.push(&make_replaceable(&format!("hello {i}"), 1), 0);
        }
        assert!(b.allocated_bytes() > one);
    }

    #[test]
    fn an_empty_builder_serializes_to_a_valid_empty_chunk() {
        let b = ChunkBuilder::new();
        assert_eq!(b.to_record_batch().unwrap().num_rows(), 0);
        assert!(decode_chunk(&b.serialize(9).unwrap()).is_empty());
    }

    // ------------------------------------------------------------------
    // Buffer layout and memory accounting
    // ------------------------------------------------------------------

    /// Bytes the buffers hold (their lengths, not their capacities).
    fn used_bytes(b: &ChunkBuilder) -> usize {
        fn column(c: &Utf8Column) -> usize {
            c.offsets.len() * 4 + c.values.len()
        }
        column(&b.ids)
            + column(&b.pubkeys)
            + column(&b.contents)
            + column(&b.tag_strings)
            + column(&b.sigs)
            + column(&b.d_tags)
            + b.kinds.len() * 4
            + b.created_at.len() * 8
            + b.ingested_at.len() * 8
            + b.tag_offsets.len() * 4
            + b.event_tag_offsets.len() * 4
            + b.d_tag_present.len()
    }

    /// `n` follow lists of `tags` distinct `["p", <64 hex>]` tags each, by one
    /// author, with empty content.
    fn follow_lists(n: usize, tags: usize) -> Vec<Event> {
        let keys = Keys::generate();
        (0..n)
            .map(|i| {
                let list = (0..tags)
                    .map(|j| Tag::parse(["p", &format!("{:064x}", i * tags + j)]).unwrap())
                    .collect();
                signed_with(&keys, 3, "", list, 1_700_000_000 + i as u64)
            })
            .collect()
    }

    /// Every value is held once, with one offset per value plus a leading
    /// zero in each offset buffer: nothing duplicated, nothing per allocation.
    #[test]
    fn the_layout_holds_each_value_exactly_once() {
        const N: usize = 3;
        const T: usize = 4;
        let mut b = ChunkBuilder::new();
        for (i, ev) in follow_lists(N, T).iter().enumerate() {
            b.push(ev, i as u64);
        }
        let strings = 64 + 64 + 128; // id, pubkey and sig per event
        let string_columns = 5; // id, pubkey, content, sig, d_tag
        let expected = N * strings
            + string_columns * 4 * (N + 1)
            + N * T * 65 // "p" and 64 hex chars per tag
            + 4 * (2 * N * T + 1) // an offset per tag string
            + 4 * (N * T + 1) // an offset per tag
            + 4 * (N + 1) // an offset per event's tags
            + N * (4 + 8 + 8 + 1); // kind, created_at, ingested_at, d_tag present
        assert_eq!(used_bytes(&b), expected);
    }

    /// The case that motivated the flat layout. A `["p", <hex>]` tag holds 77
    /// bytes here (65 of strings, three 4-byte offsets) where one heap
    /// allocation per value would take about 200. Growth slack comes on top: at
    /// most a quarter on buffers past 1 MiB, at most double on smaller ones.
    #[test]
    fn follow_lists_cost_close_to_their_bytes() {
        const LISTS: usize = 200;
        const TAGS: usize = 620;
        let events = follow_lists(LISTS, TAGS);
        let mut b = ChunkBuilder::new();
        for (i, ev) in events.iter().enumerate() {
            b.push(ev, i as u64);
        }
        let used = used_bytes(&b);
        let allocated = b.allocated_bytes();
        assert!(
            allocated >= used,
            "capacity {allocated} below contents {used}"
        );
        let per_tag = allocated / (LISTS * TAGS);
        assert!(
            (77..110).contains(&per_tag),
            "{per_tag} bytes per tag (allocated {allocated}, used {used})"
        );

        let mut expected: Vec<DecodedRow> = events
            .iter()
            .enumerate()
            .map(|(i, e)| expected_row(e, i as u64))
            .collect();
        sort_rows(&mut expected);
        let mut decoded = decode_chunk(&b.serialize(1).unwrap());
        sort_rows(&mut decoded);
        assert_eq!(decoded, expected);
    }

    /// One very large follow list round-trips, and costs what its bytes do.
    #[test]
    fn a_very_large_follow_list_round_trips() {
        const TAGS: usize = 70_000;
        let ev = &follow_lists(1, TAGS)[0];
        let mut b = ChunkBuilder::new();
        b.push(ev, 7);
        let allocated = b.allocated_bytes();
        assert!(allocated < TAGS * 110, "{allocated} bytes for {TAGS} tags");
        assert_eq!(
            decode_chunk(&b.serialize(1).unwrap()),
            vec![expected_row(ev, 7)]
        );
    }

    /// A tag whose only string is empty costs its offsets, 8 bytes, and that
    /// cost is counted.
    #[test]
    fn tags_with_empty_strings_are_counted_and_round_trip() {
        const TAGS: usize = 20_000;
        let tags: Vec<Tag> = (0..TAGS).map(|_| Tag::parse([""]).unwrap()).collect();
        let ev = signed(1, "", tags, 1_700_000_000);
        let mut b = ChunkBuilder::new();
        b.push(&ev, 1);
        assert!(b.allocated_bytes() >= TAGS * 8);
        assert_eq!(
            decode_chunk(&b.serialize(9).unwrap()),
            vec![expected_row(&ev, 1)]
        );
    }

    /// Tag offsets must line up across event boundaries: events with no tags,
    /// one-element tags, and empty strings, between tagged events.
    #[test]
    fn tag_lists_keep_their_shape_across_events() {
        let shapes: Vec<Vec<Vec<&str>>> = vec![
            vec![],
            vec![
                vec!["p", "a"],
                vec!["e", "b", "wss://relay.example", "root"],
            ],
            vec![],
            vec![vec!["-"]],
            vec![vec!["t", ""], vec!["", ""], vec!["x"]],
            vec![],
            vec![vec!["alt", "🤙"]],
        ];
        let keys = Keys::generate();
        let events: Vec<Event> = shapes
            .iter()
            .enumerate()
            .map(|(i, shape)| {
                let tags = shape
                    .iter()
                    .map(|t| Tag::parse(t.clone()).unwrap())
                    .collect();
                signed_with(&keys, 1, &format!("e{i}"), tags, 1_700_000_000 + i as u64)
            })
            .collect();
        let mut b = ChunkBuilder::new();
        for (i, ev) in events.iter().enumerate() {
            b.push(ev, i as u64);
        }

        // Arrival order, straight from the buffers.
        let batch = b.to_record_batch().unwrap();
        let tags = batch
            .column_by_name("tags")
            .unwrap()
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        for (i, shape) in shapes.iter().enumerate() {
            assert_eq!(decode_tags_row(tags, i), *shape, "row {i}");
        }

        // And through a Parquet file.
        let mut expected: Vec<DecodedRow> = events
            .iter()
            .enumerate()
            .map(|(i, e)| expected_row(e, i as u64))
            .collect();
        sort_rows(&mut expected);
        let mut decoded = decode_chunk(&b.serialize(9).unwrap());
        sort_rows(&mut decoded);
        assert_eq!(decoded, expected);
    }

    /// `d_tag` is `Tags::identifier()`: the first `d` tag's value, and only
    /// when that tag has exactly two elements. Readers that pick the latest
    /// version of an addressable event partition on it, so its edge cases
    /// are pinned here.
    #[test]
    fn d_tag_is_the_first_d_tag_when_it_has_two_elements() {
        let cases: Vec<(Vec<Tag>, Option<&str>)> = vec![
            (vec![], None),
            (vec![Tag::identifier("x")], Some("x")),
            (vec![Tag::identifier("")], Some("")),
            (vec![Tag::identifier("x"), Tag::identifier("y")], Some("x")),
            (vec![Tag::parse(["d", "x", "y"]).unwrap()], None),
            (vec![Tag::parse(["d"]).unwrap(), Tag::identifier("x")], None),
            (vec![Tag::parse(["D", "x"]).unwrap()], None),
        ];
        let keys = Keys::generate();
        let events: Vec<Event> = cases
            .iter()
            .enumerate()
            .map(|(i, (tags, _))| {
                signed_with(&keys, 30063, "", tags.clone(), 1_700_000_000 + i as u64)
            })
            .collect();
        let mut b = ChunkBuilder::new();
        for (i, ev) in events.iter().enumerate() {
            b.push(ev, i as u64);
        }
        let batch = b.to_record_batch().unwrap();
        let d_tag = col_str(&batch, "d_tag");
        for (i, (_, want)) in cases.iter().enumerate() {
            let got = (!d_tag.is_null(i)).then(|| d_tag.value(i));
            assert_eq!(got, *want, "case {i}");
            assert_eq!(got, events[i].tags.identifier(), "case {i} vs identifier()");
        }
    }

    /// A failed upload retries from the same builder, so serializing must not
    /// consume or change it.
    #[test]
    fn serialize_leaves_the_builder_intact_for_a_retry() {
        let mut b = ChunkBuilder::new();
        b.push(&make_replaceable("first", 1), 1);
        let first = b.serialize(9).unwrap();
        assert_eq!(b.serialize(9).unwrap(), first, "same rows, same bytes");
        b.push(&make_addressable("second"), 2);
        assert_eq!(decode_chunk(&b.serialize(9).unwrap()).len(), 2);
    }

    // ------------------------------------------------------------------
    // Growth policy
    // ------------------------------------------------------------------

    #[test]
    fn small_buffers_double_and_large_ones_grow_by_a_quarter() {
        const STEP: usize = 4096;
        let mut v: Vec<u8> = Vec::new();
        let mut capacities = vec![0];
        while v.len() < 8 * GROWTH_DOUBLING_LIMIT {
            grow_for(&mut v, STEP);
            v.extend_from_slice(&[0; STEP]);
            if v.capacity() != *capacities.last().unwrap() {
                capacities.push(v.capacity());
            }
        }
        for pair in capacities.windows(2) {
            let (before, after) = (pair[0], pair[1]);
            if before < GROWTH_DOUBLING_LIMIT {
                assert_eq!(after, (2 * before).max(STEP), "{before} -> {after}");
            } else {
                assert_eq!(after, before + before / 4, "{before} -> {after}");
            }
        }
        assert!(
            v.capacity() <= v.len() + v.len() / 4 + STEP,
            "{} bytes allocated for {}",
            v.capacity(),
            v.len()
        );
    }

    #[test]
    fn growth_is_never_short_of_a_large_append() {
        let mut v: Vec<u8> = Vec::new();
        grow_for(&mut v, 3 * GROWTH_DOUBLING_LIMIT);
        assert_eq!(v.capacity(), 3 * GROWTH_DOUBLING_LIMIT);
        v.resize(3 * GROWTH_DOUBLING_LIMIT, 0);
        grow_for(&mut v, 2 * GROWTH_DOUBLING_LIMIT);
        assert_eq!(
            v.capacity(),
            5 * GROWTH_DOUBLING_LIMIT,
            "a quarter is not enough here"
        );
    }

    #[test]
    fn growth_starts_small() {
        let mut v: Vec<i64> = Vec::new();
        push_grown(&mut v, 1);
        assert_eq!(v.capacity(), GROWTH_FIRST_ELEMENTS);
    }

    #[test]
    #[should_panic(expected = "2 GiB offset range")]
    fn an_offset_past_arrows_range_panics() {
        arrow_offset(usize::try_from(i32::MAX).unwrap() + 1);
    }

    /// Regression: with parquet-rs's default bloom-filter NDV (1,000,000)
    /// every chunk — even tiny ones — landed at ~16 MiB because each bloom
    /// is sized for that NDV regardless of row count. We size NDV from the
    /// batch instead, with a small floor. A 20-row chunk's serialized size
    /// must therefore stay well under 100 KiB. If this regresses we'll see
    /// it instantly: a fresh backfill goes from ~50 MiB on disk to ~1 GiB.
    #[test]
    fn small_chunk_does_not_balloon_from_oversized_bloom_filters() {
        let mut b = ChunkBuilder::new();
        for i in 0..20 {
            b.push(&make_replaceable(&format!("e{i}"), 1_000_000 + i), i);
        }
        let bytes = b.serialize(9).unwrap();
        assert!(
            bytes.len() < 100 * 1024,
            "20-row chunk serialized to {} bytes (expected < 100 KiB); \
             check that bloom filter NDV is sized from the batch, not the parquet-rs default",
            bytes.len()
        );
    }
}
