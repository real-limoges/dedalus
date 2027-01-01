//! Extraction checkpoints, saved after each chunk is flushed.
//! Resuming truncates each CSV and `content.jsonl` to its recorded length, then continues from the
//! `ResumePoint`, so no page is skipped or written twice.

use crate::atomic_file::write_atomically;
use crate::config::CHECKPOINT_VERSION;
use crate::stats::ExtractionStats;
use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::fs;
use std::path::{Path, PathBuf};
use std::time::SystemTime;
use tracing::{debug, info};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CheckpointStats {
    pub articles_processed: u64,
    pub edges_extracted: u64,
    pub blobs_written: u64,
    pub invalid_links: u64,
    pub categories_found: u64,
    pub category_edges: u64,
    pub see_also_edges: u64,
    pub infoboxes_extracted: u64,
    pub images_found: u64,
    pub external_links_found: u64,
}

/// How far into the dump a run has fully written its output.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ResumePoint {
    AfterPages(u64),
    AfterStreams(usize),
}

/// A checkpoint is used only by a run with an identical identity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunIdentity {
    pub input_path: String,
    pub input_mtime: u64,
    pub input_size: u64,
    pub output_dir: String,
    pub multistream: bool,
}

impl RunIdentity {
    pub fn of(input_path: &str, output_dir: &str, multistream: bool) -> Result<Self> {
        let metadata = fs::metadata(input_path)
            .with_context(|| format!("Failed to get metadata for: {}", input_path))?;
        let input_mtime = metadata
            .modified()
            .context("Failed to get modification time")?
            .duration_since(SystemTime::UNIX_EPOCH)
            .context("Invalid modification time")?
            .as_secs();
        Ok(Self {
            input_path: input_path.to_string(),
            input_mtime,
            input_size: metadata.len(),
            output_dir: output_dir.to_string(),
            multistream,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Checkpoint {
    pub version: u32,
    pub identity: RunIdentity,
    pub resume_point: ResumePoint,
    /// Counted from the start of the dump, for `--limit`.
    pub pages_read: u64,
    /// The eight CSVs and `content.jsonl`.
    pub file_lengths: Vec<(String, u64)>,
    pub stats: CheckpointStats,
}

#[must_use]
pub fn checkpoint_path(output_dir: &str) -> PathBuf {
    Path::new(output_dir).join("checkpoint.bin")
}

/// What `load_if_valid` found at the checkpoint path.
#[derive(Debug)]
pub enum CheckpointLoad {
    Valid(Checkpoint),
    Missing,
    Corrupt(String),
    TrailingBytes(usize),
    VersionMismatch { saved: u32, current: u32 },
    OtherRun,
}

impl CheckpointLoad {
    pub fn reason(&self) -> &'static str {
        match self {
            CheckpointLoad::Valid(_) => "valid",
            CheckpointLoad::Missing => "missing",
            CheckpointLoad::Corrupt(_) => "corrupt",
            CheckpointLoad::TrailingBytes(_) => "trailing bytes",
            CheckpointLoad::VersionMismatch { .. } => "version mismatch",
            CheckpointLoad::OtherRun => "different run",
        }
    }
}

pub fn load_if_valid(identity: &RunIdentity) -> Result<CheckpointLoad> {
    let path = checkpoint_path(&identity.output_dir);
    if !path.exists() {
        return Ok(CheckpointLoad::Missing);
    }

    // postcard's try_take_n checks a length prefix against the bytes left,
    // and serde's size_hint::cautious caps the allocation.
    let bytes = fs::read(&path).context("Failed to read checkpoint file")?;

    let checkpoint: Checkpoint = match postcard::take_from_bytes(&bytes) {
        Ok((c, [])) => c,
        Ok((_, rest)) => return Ok(CheckpointLoad::TrailingBytes(rest.len())),
        Err(e) => return Ok(CheckpointLoad::Corrupt(e.to_string())),
    };

    if checkpoint.version != CHECKPOINT_VERSION {
        return Ok(CheckpointLoad::VersionMismatch {
            saved: checkpoint.version,
            current: CHECKPOINT_VERSION,
        });
    }

    if checkpoint.identity != *identity {
        return Ok(CheckpointLoad::OtherRun);
    }

    info!(
        resume_point = ?checkpoint.resume_point,
        articles = checkpoint.stats.articles_processed,
        "Loaded valid checkpoint"
    );
    Ok(CheckpointLoad::Valid(checkpoint))
}

pub fn clear(output_dir: &str) -> Result<()> {
    let path = checkpoint_path(output_dir);
    if path.exists() {
        fs::remove_file(&path)
            .with_context(|| format!("Failed to remove checkpoint file: {:?}", path))?;
        info!("Checkpoint cleared");
    }
    Ok(())
}

#[derive(Debug, Clone)]
pub struct CheckpointManager {
    identity: RunIdentity,
}

impl CheckpointManager {
    #[must_use]
    pub fn new(identity: RunIdentity) -> Self {
        Self { identity }
    }

    /// Call only after everything up to `resume_point` is written and flushed.
    pub fn save(
        &self,
        resume_point: ResumePoint,
        pages_read: u64,
        file_lengths: Vec<(String, u64)>,
        stats: &ExtractionStats,
    ) -> Result<()> {
        let checkpoint = Checkpoint {
            version: CHECKPOINT_VERSION,
            identity: self.identity.clone(),
            resume_point,
            pages_read,
            file_lengths,
            stats: stats.to_checkpoint(),
        };

        write_atomically(&checkpoint_path(&self.identity.output_dir), |writer| {
            postcard::to_io(&checkpoint, writer)
                .map(|_| ())
                .context("Failed to serialize checkpoint")
        })?;

        debug!(resume_point = ?resume_point, articles = stats.articles(), "Checkpoint saved");
        Ok(())
    }

    pub fn clear(&self) -> Result<()> {
        clear(&self.identity.output_dir)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs::File;
    use std::io::Write;
    use tempfile::TempDir;

    fn create_test_input(dir: &TempDir) -> PathBuf {
        let path = dir.path().join("test_input.txt");
        let mut file = File::create(&path).unwrap();
        writeln!(file, "test content").unwrap();
        path
    }

    fn identity(input: &Path, output: &str) -> RunIdentity {
        RunIdentity::of(input.to_str().unwrap(), output, false).unwrap()
    }

    fn save_sample(id: &RunIdentity, stats: &ExtractionStats) {
        CheckpointManager::new(id.clone())
            .save(
                ResumePoint::AfterPages(42),
                42,
                vec![("nodes.csv".to_string(), 100)],
                stats,
            )
            .unwrap();
    }

    #[test]
    fn checkpoint_path_returns_correct_path() {
        let path = checkpoint_path("/output/dir");
        assert_eq!(path, PathBuf::from("/output/dir/checkpoint.bin"));
    }

    #[test]
    fn missing_checkpoint_is_reported() {
        let dir = TempDir::new().unwrap();
        let input_path = create_test_input(&dir);
        let id = identity(&input_path, dir.path().to_str().unwrap());
        assert!(matches!(
            load_if_valid(&id).unwrap(),
            CheckpointLoad::Missing
        ));
    }

    #[test]
    fn checkpoint_manager_save_and_load() {
        let dir = TempDir::new().unwrap();
        let input_path = create_test_input(&dir);
        let id = identity(&input_path, dir.path().to_str().unwrap());

        let stats = ExtractionStats::new();
        stats.inc_articles();
        stats.inc_articles();
        stats.add_edges(10);
        save_sample(&id, &stats);

        let loaded = match load_if_valid(&id).unwrap() {
            CheckpointLoad::Valid(checkpoint) => checkpoint,
            other => panic!("expected a valid checkpoint, got {other:?}"),
        };
        assert_eq!(loaded.resume_point, ResumePoint::AfterPages(42));
        assert_eq!(loaded.pages_read, 42);
        assert_eq!(loaded.file_lengths, vec![("nodes.csv".to_string(), 100)]);
        assert_eq!(loaded.stats.articles_processed, 2);
        assert_eq!(loaded.stats.edges_extracted, 10);
    }

    #[test]
    fn checkpoint_invalidated_by_input_change() {
        let dir = TempDir::new().unwrap();
        let input_path = create_test_input(&dir);
        let output_dir = dir.path().to_str().unwrap();
        save_sample(&identity(&input_path, output_dir), &ExtractionStats::new());

        // A different size is caught even within the same mtime second.
        let mut file = File::create(&input_path).unwrap();
        writeln!(file, "modified content that is longer").unwrap();

        let id = identity(&input_path, output_dir);
        assert!(matches!(
            load_if_valid(&id).unwrap(),
            CheckpointLoad::OtherRun
        ));
    }

    #[test]
    fn checkpoint_invalidated_by_reading_mode_change() {
        let dir = TempDir::new().unwrap();
        let input_path = create_test_input(&dir);
        let output_dir = dir.path().to_str().unwrap();
        save_sample(&identity(&input_path, output_dir), &ExtractionStats::new());

        let mut id = identity(&input_path, output_dir);
        id.multistream = true;
        assert!(matches!(
            load_if_valid(&id).unwrap(),
            CheckpointLoad::OtherRun
        ));
    }

    #[test]
    fn clear_removes_checkpoint() {
        let dir = TempDir::new().unwrap();
        let input_path = create_test_input(&dir);
        let output_dir = dir.path().to_str().unwrap();
        save_sample(&identity(&input_path, output_dir), &ExtractionStats::new());

        let path = checkpoint_path(output_dir);
        assert!(path.exists());

        clear(output_dir).unwrap();
        assert!(!path.exists());
    }

    #[test]
    fn clear_ok_when_no_checkpoint() {
        let dir = TempDir::new().unwrap();
        let output_dir = dir.path().to_str().unwrap();
        assert!(clear(output_dir).is_ok());
    }

    #[test]
    fn a_length_prefix_past_the_file_end_is_rejected() {
        let dir = TempDir::new().unwrap();
        let input_path = create_test_input(&dir);
        let output_dir = dir.path().to_str().unwrap();
        let id = identity(&input_path, output_dir);

        let mut bytes = postcard::to_allocvec(&CHECKPOINT_VERSION).unwrap();
        bytes.extend(postcard::to_allocvec(&1_000_000usize).unwrap());
        File::create(checkpoint_path(output_dir))
            .unwrap()
            .write_all(&bytes)
            .unwrap();

        assert!(matches!(
            load_if_valid(&id).unwrap(),
            CheckpointLoad::Corrupt(_)
        ));
    }

    #[test]
    fn corrupt_checkpoint_is_reported() {
        let dir = TempDir::new().unwrap();
        let input_path = create_test_input(&dir);
        let output_dir = dir.path().to_str().unwrap();
        let checkpoint_file = checkpoint_path(output_dir);

        let mut file = File::create(&checkpoint_file).unwrap();
        file.write_all(b"not valid postcard").unwrap();

        let id = identity(&input_path, output_dir);
        assert!(matches!(
            load_if_valid(&id).unwrap(),
            CheckpointLoad::Corrupt(_)
        ));
    }
}
