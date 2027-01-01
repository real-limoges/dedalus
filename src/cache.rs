//! `WikiIndex` saved as `index.cache` with `postcard`.
//! A cache is used only when its version, input path, mtime and size all match.

use crate::atomic_file::write_atomically;
use crate::config::CACHE_VERSION;
use crate::index::WikiIndex;
use anyhow::{Context, Result};
use rustc_hash::FxHashMap;
use serde::{Deserialize, Serialize};
use std::fs;
use std::path::{Path, PathBuf};
use std::time::SystemTime;
use tracing::info;

#[derive(Serialize, Deserialize)]
pub struct CacheMetadata {
    pub version: u32,
    pub input_path: String,
    pub input_mtime: u64,
    pub input_size: u64,
    pub article_count: usize,
    pub redirect_count: usize,
}

/// postcard writes a map as a sequence of pairs, so reading `Vec`s lets
/// `to_map` build each map at its exact capacity instead of rehashing.
#[derive(Deserialize)]
struct IndexCacheDe {
    metadata: CacheMetadata,
    articles: Vec<(String, u32)>,
    redirects: Vec<(String, u32)>,
}

/// Borrows the maps so writing does not clone ~17M strings.
#[derive(Serialize)]
struct IndexCacheSer<'a> {
    metadata: CacheMetadata,
    articles: &'a FxHashMap<String, u32>,
    redirects: &'a FxHashMap<String, u32>,
}

fn to_map(pairs: Vec<(String, u32)>) -> FxHashMap<String, u32> {
    let mut map = FxHashMap::with_capacity_and_hasher(pairs.len(), Default::default());
    map.extend(pairs);
    map
}

#[must_use]
pub fn cache_path(output_dir: &str) -> PathBuf {
    Path::new(output_dir).join("index.cache")
}

fn get_input_metadata(input_path: &str) -> Result<(u64, u64)> {
    let metadata = fs::metadata(input_path)
        .with_context(|| format!("Failed to get metadata for: {}", input_path))?;
    let mtime = metadata
        .modified()
        .context("Failed to get modification time")?
        .duration_since(SystemTime::UNIX_EPOCH)
        .context("Invalid modification time")?
        .as_secs();
    let size = metadata.len();
    Ok((mtime, size))
}

/// What `try_load_index` found at the cache path.
#[derive(Debug)]
pub enum CacheLoad {
    Loaded(WikiIndex),
    Missing,
    Corrupt(String),
    TrailingBytes(usize),
    VersionMismatch {
        cached: u32,
        current: u32,
    },
    OtherInput {
        cached: String,
    },
    InputChanged {
        cached_mtime: u64,
        cached_size: u64,
        current_mtime: u64,
        current_size: u64,
    },
}

impl CacheLoad {
    pub fn reason(&self) -> &'static str {
        match self {
            CacheLoad::Loaded(_) => "loaded",
            CacheLoad::Missing => "missing",
            CacheLoad::Corrupt(_) => "corrupt",
            CacheLoad::TrailingBytes(_) => "trailing bytes",
            CacheLoad::VersionMismatch { .. } => "version mismatch",
            CacheLoad::OtherInput { .. } => "different input path",
            CacheLoad::InputChanged { .. } => "input changed",
        }
    }
}

pub fn try_load_index(cache_path: &Path, input_path: &str) -> Result<CacheLoad> {
    if !cache_path.exists() {
        return Ok(CacheLoad::Missing);
    }

    // postcard's try_take_n checks a length prefix against the bytes left,
    // and serde's size_hint::cautious caps the allocation.
    let bytes = fs::read(cache_path).context("Failed to read cache file")?;

    let cache: IndexCacheDe = match postcard::take_from_bytes(&bytes) {
        Ok((c, [])) => c,
        Ok((_, rest)) => return Ok(CacheLoad::TrailingBytes(rest.len())),
        Err(e) => return Ok(CacheLoad::Corrupt(e.to_string())),
    };

    if cache.metadata.version != CACHE_VERSION {
        return Ok(CacheLoad::VersionMismatch {
            cached: cache.metadata.version,
            current: CACHE_VERSION,
        });
    }

    if cache.metadata.input_path != input_path {
        return Ok(CacheLoad::OtherInput {
            cached: cache.metadata.input_path,
        });
    }

    let (mtime, size) = get_input_metadata(input_path)?;
    if cache.metadata.input_mtime != mtime || cache.metadata.input_size != size {
        return Ok(CacheLoad::InputChanged {
            cached_mtime: cache.metadata.input_mtime,
            cached_size: cache.metadata.input_size,
            current_mtime: mtime,
            current_size: size,
        });
    }

    info!(
        articles = cache.metadata.article_count,
        redirects = cache.metadata.redirect_count,
        "Index loaded from cache"
    );

    Ok(CacheLoad::Loaded(WikiIndex::from_resolved(
        to_map(cache.articles),
        to_map(cache.redirects),
    )))
}

pub fn save_index(index: &WikiIndex, input_path: &str, output_dir: &str) -> Result<()> {
    let path = cache_path(output_dir);

    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("Failed to create directory: {:?}", parent))?;
    }

    let (mtime, size) = get_input_metadata(input_path)?;
    let (articles, redirects) = index.maps();
    let (article_count, redirect_count) = index.stats();

    let cache = IndexCacheSer {
        metadata: CacheMetadata {
            version: CACHE_VERSION,
            input_path: input_path.to_string(),
            input_mtime: mtime,
            input_size: size,
            article_count,
            redirect_count,
        },
        articles,
        redirects,
    };

    write_atomically(&path, |writer| {
        postcard::to_io(&cache, writer)
            .map(|_| ())
            .context("Failed to serialize index cache")
    })?;

    info!(
        articles = article_count,
        redirects = redirect_count,
        path = ?path,
        "Index cache saved"
    );

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs::File;
    use std::io::Write;
    use tempfile::TempDir;

    fn load_cache(cache_path: &Path, input_path: &str) -> CacheLoad {
        try_load_index(cache_path, input_path).unwrap()
    }

    fn create_test_input(dir: &TempDir) -> PathBuf {
        let path = dir.path().join("test_input.txt");
        let mut file = File::create(&path).unwrap();
        writeln!(file, "test content").unwrap();
        path
    }

    fn create_test_index() -> WikiIndex {
        WikiIndex::new(
            [("Article1".to_string(), 1), ("Article2".to_string(), 2)]
                .into_iter()
                .collect(),
            [("Redirect1".to_string(), "Article1".to_string())]
                .into_iter()
                .collect(),
        )
    }

    #[test]
    fn cache_path_returns_correct_path() {
        let path = cache_path("/output/dir");
        assert_eq!(path, PathBuf::from("/output/dir/index.cache"));
    }

    #[test]
    fn missing_cache_is_reported() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("nonexistent.cache");
        assert!(matches!(
            load_cache(&path, "/some/input"),
            CacheLoad::Missing
        ));
    }

    #[test]
    fn save_and_load_index_roundtrip() {
        let dir = TempDir::new().unwrap();
        let input_path = create_test_input(&dir);
        let input_str = input_path.to_str().unwrap();
        let output_dir = dir.path().to_str().unwrap();

        let original = create_test_index();
        save_index(&original, input_str, output_dir).unwrap();

        let cache_file = cache_path(output_dir);
        let loaded = match load_cache(&cache_file, input_str) {
            CacheLoad::Loaded(index) => index,
            other => panic!("expected a loaded cache, got {other:?}"),
        };

        assert_eq!(loaded.resolve_id("Article1"), Some(1));
        assert_eq!(loaded.resolve_id("Article2"), Some(2));
        assert_eq!(loaded.resolve_id("Redirect1"), Some(1));
    }

    #[test]
    fn try_load_validates_and_returns_index() {
        let dir = TempDir::new().unwrap();
        let input_path = create_test_input(&dir);
        let input_str = input_path.to_str().unwrap();
        let output_dir = dir.path().to_str().unwrap();

        let index = create_test_index();
        save_index(&index, input_str, output_dir).unwrap();

        let cache_file = cache_path(output_dir);
        let loaded = match load_cache(&cache_file, input_str) {
            CacheLoad::Loaded(index) => index,
            other => panic!("expected a loaded cache, got {other:?}"),
        };
        assert_eq!(loaded.resolve_id("Article1"), Some(1));
    }

    #[test]
    fn a_saved_cache_is_loaded() {
        let dir = TempDir::new().unwrap();
        let input_path = create_test_input(&dir);
        let input_str = input_path.to_str().unwrap();
        let output_dir = dir.path().to_str().unwrap();

        let index = create_test_index();
        save_index(&index, input_str, output_dir).unwrap();

        let cache_file = cache_path(output_dir);
        assert!(matches!(
            load_cache(&cache_file, input_str),
            CacheLoad::Loaded(_)
        ));
    }

    #[test]
    fn a_modified_input_is_reported() {
        let dir = TempDir::new().unwrap();
        let input_path = create_test_input(&dir);
        let input_str = input_path.to_str().unwrap();
        let output_dir = dir.path().to_str().unwrap();

        let index = create_test_index();
        save_index(&index, input_str, output_dir).unwrap();

        std::thread::sleep(std::time::Duration::from_millis(10));
        let mut file = File::create(&input_path).unwrap();
        writeln!(file, "modified content that is longer").unwrap();

        let cache_file = cache_path(output_dir);
        assert!(matches!(
            load_cache(&cache_file, input_str),
            CacheLoad::InputChanged { .. }
        ));
    }

    #[test]
    fn a_different_input_path_is_reported() {
        let dir = TempDir::new().unwrap();
        let input_path = create_test_input(&dir);
        let input_str = input_path.to_str().unwrap();
        let output_dir = dir.path().to_str().unwrap();

        let index = create_test_index();
        save_index(&index, input_str, output_dir).unwrap();

        let cache_file = cache_path(output_dir);
        assert!(matches!(
            load_cache(&cache_file, "/different/input/path"),
            CacheLoad::OtherInput { .. }
        ));
    }

    #[test]
    fn a_corrupt_cache_is_reported() {
        let dir = TempDir::new().unwrap();
        let cache_file = dir.path().join("index.cache");

        let mut file = File::create(&cache_file).unwrap();
        file.write_all(b"not valid postcard data").unwrap();

        assert!(matches!(
            load_cache(&cache_file, "/some/input"),
            CacheLoad::Corrupt(_)
        ));
    }

    #[test]
    fn trailing_bytes_are_reported() {
        let dir = TempDir::new().unwrap();
        let input_path = create_test_input(&dir);
        let input_str = input_path.to_str().unwrap();
        let output_dir = dir.path().to_str().unwrap();

        save_index(&create_test_index(), input_str, output_dir).unwrap();
        let cache_file = cache_path(output_dir);
        let mut file = fs::OpenOptions::new()
            .append(true)
            .open(&cache_file)
            .unwrap();
        file.write_all(b"extra").unwrap();

        assert!(matches!(
            load_cache(&cache_file, input_str),
            CacheLoad::TrailingBytes(5)
        ));
    }

    #[test]
    fn save_index_creates_parent_directories() {
        let dir = TempDir::new().unwrap();
        let input_path = create_test_input(&dir);
        let input_str = input_path.to_str().unwrap();
        let nested_output = dir.path().join("nested").join("deep").join("output");
        let output_dir = nested_output.to_str().unwrap();

        let index = create_test_index();
        save_index(&index, input_str, output_dir).unwrap();

        let cache_file = cache_path(output_dir);
        assert!(cache_file.exists());
    }
}
