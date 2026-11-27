//! Dedalus: Wikipedia dump extraction pipeline producing graph CSVs, analytics and DuckDB
//!
//! The passes, in order:
//!
//! 1. [`index`]: title-to-ID map and redirect table, built without reading article text.
//! 2. [`extract`]: articles in parallel into CSV files and JSON blobs.
//! 3. [`merge`] (when sharded): CSV shards into single files, deduplicated across shards.
//! 4. [`analytics`]: PageRank, label-propagation communities and degree into `analytics.csv`.
//! 5. [`load`]: the merged CSVs and `analytics.csv` into one DuckDB file.

pub mod analytics;
pub mod atomic_file;
pub mod cache;
pub mod checkpoint;
pub mod config;
pub mod content;
pub mod csv_util;
pub mod download;
pub mod extract;
pub mod index;
pub mod infobox;
pub mod load;
pub mod merge;
pub mod models;
pub mod multistream;
pub mod parser;
pub mod stats;
pub mod title;
pub mod tui;

pub use checkpoint::{Checkpoint, CheckpointManager};
pub use csv_util::CsvType;
pub use extract::ExtractionConfig;
pub use index::WikiIndex;
pub use models::{ArticleBlob, EdgeType, PageType, WikiPage};
pub use parser::WikiReader;
pub use stats::ExtractionStats;
