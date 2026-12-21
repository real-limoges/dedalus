//! Dedalus: Wikipedia dump extraction pipeline producing graph CSVs, analytics and DuckDB
//!
//! The passes, in order:
//!
//! 1. [`index`]: title-to-ID map and redirect table, built without reading article text.
//! 2. [`extract`]: articles in parallel into CSV files and `content.jsonl`.
//! 3. [`analytics`]: PageRank, label-propagation communities and degree into `analytics.csv`.
//! 4. [`infobox_tables`]: infoboxes from `content.jsonl` into `infobox_fields.csv` and
//!    `infobox_field_targets.csv`, link targets resolved through the title index.
//! 5. [`load`]: the CSVs, `content.jsonl` and `analytics.csv` into one DuckDB file.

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
pub mod infobox_tables;
pub mod load;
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
