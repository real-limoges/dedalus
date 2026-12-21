//! Compile-time constants and CLI defaults.

// -- Extraction constants --

pub const REDIRECT_MAX_DEPTH: u32 = 5;

/// Pages between progress ticks.
pub const PROGRESS_INTERVAL: u32 = 1000;

/// Bump when the format or the key form changes (5: postcard replaces bincode).
pub const CACHE_VERSION: u32 = 5;

/// Bump when the format changes (5: postcard replaces bincode; 6: no CSV shard
/// count; 7: file lengths include content.jsonl; 8: no blob shard count).
pub const CHECKPOINT_VERSION: u32 = 8;

/// Pages per extraction chunk; a checkpoint is saved after each.
pub const CHECKPOINT_INTERVAL: u32 = 10_000;

/// Approximate; turns a chunk size in pages into a number of streams.
pub const PAGES_PER_STREAM: usize = 100;

// -- Buffer / capacity constants --

/// 128 KB.
pub const CSV_WRITER_BUF_SIZE: usize = 128 * 1024;

/// 256 KB, for reading the CSVs back in analytics.
pub const CSV_READER_BUF_SIZE: usize = 256 * 1024;

/// 256 KB, for bz2 decompression and cache and checkpoint I/O.
pub const BUFREADER_CAPACITY: usize = 256 * 1024;

/// Lines of `content.jsonl` the infobox pass turns into rows per parallel batch.
pub const INFOBOX_BATCH_LINES: usize = 10_000;

pub const INDEX_INITIAL_ARTICLES: usize = 8_000_000;

pub const INDEX_INITIAL_REDIRECTS: usize = 10_000_000;

// -- Analytics constants --

pub const PAGERANK_ITERATIONS: u32 = 20;

pub const PAGERANK_DAMPING: f64 = 0.85;

/// Stop once the summed absolute rank change in one iteration falls below this.
pub const PAGERANK_EPSILON: f64 = 1e-6;

pub const LABEL_PROPAGATION_MAX_ITERATIONS: u32 = 50;
