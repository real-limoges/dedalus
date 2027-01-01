//! Extraction pass: articles to CSV rows and lines of `content.jsonl`.
//!
//! Pages are processed in parallel one chunk at a time; a checkpoint is saved
//! after each chunk is flushed, so it only describes output fully on disk.

use crate::cache;
use crate::checkpoint::{self, Checkpoint, CheckpointManager, ResumePoint, RunIdentity};
use crate::config::{CSV_WRITER_BUF_SIZE, PAGES_PER_STREAM};
use crate::content;
use crate::csv_util::CsvType;
use crate::index::WikiIndex;
use crate::infobox;
use crate::models::{ArticleBlob, CONTENT_FILE, EdgeType, PageType, WikiPage};
use crate::multistream::{self, StreamRange};
use crate::parser::WikiReader;
use crate::stats::ExtractionStats;
use anyhow::{Context, Result, ensure};
use indicatif::ProgressBar;
use rayon::prelude::*;
use rustc_hash::FxHashSet;
use std::borrow::Cow;
use std::fs::{self, File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;
use tracing::{info, warn};

/// Later passes derive these from extraction's output, so extraction removes them.
const DERIVED_FILES: [&str; 3] = [
    crate::analytics::ANALYTICS_FILE,
    crate::infobox_tables::INFOBOX_FIELDS_FILE,
    crate::infobox_tables::INFOBOX_TARGETS_FILE,
];

// CSV output

type CsvRowWriter = csv::Writer<Box<dyn Write + Send>>;

/// How the pass treats output files and checkpoints.
// Only one exists per run, so the variant size gap costs nothing.
#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone)]
pub enum ExtractMode {
    DryRun,
    Fresh {
        checkpoint_mgr: CheckpointManager,
    },
    Resume {
        checkpoint: Checkpoint,
        checkpoint_mgr: CheckpointManager,
    },
}

/// Where the pages come from.
#[derive(Debug, Clone, Copy)]
pub enum Reading<'a> {
    Sequential,
    Multistream(&'a [StreamRange]),
}

fn open_sink(path: &Path, mode: &ExtractMode) -> Result<Box<dyn Write + Send>> {
    let file = match mode {
        ExtractMode::DryRun => return Ok(Box::new(std::io::sink())),
        ExtractMode::Fresh { .. } => {
            File::create(path).with_context(|| format!("Failed to create {}", path.display()))?
        }
        ExtractMode::Resume { .. } => OpenOptions::new()
            .append(true)
            .open(path)
            .with_context(|| format!("Failed to open {} for append", path.display()))?,
    };
    Ok(Box::new(BufWriter::with_capacity(
        CSV_WRITER_BUF_SIZE,
        file,
    )))
}

/// A fresh file starts with its header; a resumed one is appended to as it stands.
fn open_csv(
    output_dir: &str,
    file_name: &str,
    header: [&str; 3],
    mode: &ExtractMode,
) -> Result<CsvRowWriter> {
    let sink = open_sink(&Path::new(output_dir).join(file_name), mode)?;
    let mut writer = csv::WriterBuilder::new()
        .has_headers(false)
        .from_writer(sink);
    if !matches!(mode, ExtractMode::Resume { .. }) {
        writer
            .write_record(header)
            .with_context(|| format!("Failed to write header of {file_name}"))?;
    }
    Ok(writer)
}

fn output_file_names() -> Vec<String> {
    CsvType::ALL
        .iter()
        .map(|csv_type| csv_type.file_name())
        .chain([CONTENT_FILE.to_string()])
        .collect()
}

struct EntityFiles {
    nodes: CsvRowWriter,
    relationships: CsvRowWriter,
    seen: FxHashSet<String>,
    label: &'static str,
    rel_type: &'static str,
}

impl EntityFiles {
    fn open(
        output_dir: &str,
        (nodes, relationships): (CsvType, CsvType),
        (label, rel_type): (&'static str, &'static str),
        mode: &ExtractMode,
    ) -> Result<Self> {
        let seen = match mode {
            ExtractMode::Resume { .. } => seen_names_in(output_dir, nodes)?,
            ExtractMode::Fresh { .. } | ExtractMode::DryRun => FxHashSet::default(),
        };
        let open = |csv_type: CsvType| {
            open_csv(output_dir, &csv_type.file_name(), csv_type.header(), mode)
        };
        Ok(Self {
            nodes: open(nodes)?,
            relationships: open(relationships)?,
            seen,
            label,
            rel_type,
        })
    }

    /// Node rows for new names, relationship rows for all. Returns the new count
    fn write(&mut self, id_str: &str, names: &[String]) -> Result<u64> {
        let mut new = 0;
        for name in names {
            if !self.seen.contains(name) {
                self.seen.insert(name.clone());
                self.nodes
                    .write_record([name.as_str(), name.as_str(), self.label])?;
                new += 1;
            }
            self.relationships
                .write_record([id_str, name.as_str(), self.rel_type])?;
        }
        Ok(new)
    }

    fn flush(&mut self) -> Result<()> {
        self.nodes.flush()?;
        self.relationships.flush()?;
        Ok(())
    }
}

/// Written by one owner in dump order
struct OutputFiles {
    output_dir: String,
    nodes: CsvRowWriter,
    edges: CsvRowWriter,
    categories: EntityFiles,
    images: EntityFiles,
    external_links: EntityFiles,
    content: Box<dyn Write + Send>,
}

impl OutputFiles {
    /// On resume, call after `truncate_to_checkpoint`: the dedupe sets come from the cut files.
    fn open(output_dir: &str, mode: &ExtractMode) -> Result<Self> {
        let open = |csv_type: CsvType| {
            open_csv(output_dir, &csv_type.file_name(), csv_type.header(), mode)
        };
        let entity = |files, names| EntityFiles::open(output_dir, files, names, mode);
        Ok(Self {
            output_dir: output_dir.to_string(),
            nodes: open(CsvType::Nodes)?,
            edges: open(CsvType::Edges)?,
            categories: entity(
                (CsvType::Categories, CsvType::ArticleCategories),
                ("Category", "HAS_CATEGORY"),
            )?,
            images: entity(
                (CsvType::ImageNodes, CsvType::ArticleImages),
                ("Image", "HAS_IMAGE"),
            )?,
            external_links: entity(
                (CsvType::ExternalLinkNodes, CsvType::ArticleExternalLinks),
                ("ExternalLink", "HAS_LINK"),
            )?,
            content: open_sink(&Path::new(output_dir).join(CONTENT_FILE), mode)?,
        })
    }

    /// Also counts the article
    fn append(&mut self, article: &ProcessedArticle, stats: &ExtractionStats) -> Result<()> {
        let rows = &article.rows;
        let mut id_buf = itoa::Buffer::new();
        let id_str = id_buf.format(rows.id);
        self.nodes
            .write_record([id_str, rows.title.as_str(), "Page"])?;
        let mut end_buf = itoa::Buffer::new();
        for (end_id, edge_type) in &rows.edges {
            self.edges
                .write_record([id_str, end_buf.format(*end_id), edge_type.as_str()])?;
        }
        let new = NewNames {
            categories: self.categories.write(id_str, &rows.categories)?,
            images: self.images.write(id_str, &rows.images)?,
            external_links: self.external_links.write(id_str, &rows.external_links)?,
        };
        match &article.content {
            ContentLine::Json(line) => {
                self.content.write_all(line)?;
                self.content.write_all(b"\n")?;
                stats.add_blobs(1);
            }
            ContentLine::NoText => {}
        }
        count_article(stats, rows, new);
        Ok(())
    }

    /// Write error held back by a buffer - it surfaces here
    fn flush(&mut self) -> Result<()> {
        self.nodes.flush().context("Failed to write to nodes.csv")?;
        self.edges.flush().context("Failed to write to edges.csv")?;
        self.categories.flush()?;
        self.images.flush()?;
        self.external_links.flush()?;
        self.content
            .flush()
            .with_context(|| format!("Failed to write {CONTENT_FILE}"))
    }

    /// Call right after `flush`
    fn lengths(&self) -> Result<Vec<(String, u64)>> {
        output_file_names()
            .into_iter()
            .map(|name| {
                let path = Path::new(&self.output_dir).join(&name);
                let len = fs::metadata(&path)
                    .with_context(|| format!("Failed to stat {}", path.display()))?
                    .len();
                Ok((name, len))
            })
            .collect()
    }
}

/// What the writer does after a chunk's rows are on disk
#[derive(Clone, Copy)]
enum AfterChunk {
    Checkpoint { point: ResumePoint, pages_read: u64 },
    NoCheckpoint,
}

/// A chunk whose rows and blobs are waiting for the writer
struct ProcessedChunk {
    articles: Vec<ProcessedArticle>,
    after: AfterChunk,
}

fn write_chunk(
    files: &mut OutputFiles,
    chunk: ProcessedChunk,
    mode: &ExtractMode,
    stats: &ExtractionStats,
) -> Result<()> {
    for article in &chunk.articles {
        files.append(article, stats)?;
    }
    files.flush()?;
    if let (
        ExtractMode::Fresh { checkpoint_mgr } | ExtractMode::Resume { checkpoint_mgr, .. },
        AfterChunk::Checkpoint { point, pages_read },
    ) = (mode, chunk.after)
    {
        checkpoint_mgr.save(point, pages_read, files.lengths()?, stats)?;
    }
    Ok(())
}

/// Drops rows written after the checkpoint, including a half-written one.
fn truncate_to_checkpoint(output_dir: &str, file_lengths: &[(String, u64)]) -> Result<()> {
    for (name, len) in file_lengths {
        let path = Path::new(output_dir).join(name);
        let file = OpenOptions::new()
            .write(true)
            .open(&path)
            .with_context(|| format!("Cannot resume: {} is missing", path.display()))?;
        let actual = file.metadata()?.len();
        ensure!(
            actual >= *len,
            "Cannot resume: {} is shorter ({actual} bytes) than at the checkpoint ({len} bytes)",
            path.display()
        );
        file.set_len(*len)
            .with_context(|| format!("Failed to truncate {}", path.display()))?;
    }
    Ok(())
}

/// Names already in a node CSV, so a resumed run does not repeat them.
fn seen_names_in(output_dir: &str, csv_type: CsvType) -> Result<FxHashSet<String>> {
    let name = csv_type.file_name();
    let path = Path::new(output_dir).join(&name);
    let mut reader = csv::Reader::from_path(&path)
        .with_context(|| format!("Failed to read {}", path.display()))?;
    let mut seen = FxHashSet::default();
    for record in reader.records() {
        let record = record.with_context(|| format!("Malformed row in {name}"))?;
        if let Some(id) = record.get(0) {
            seen.insert(id.to_string());
        }
    }
    Ok(seen)
}

// Per-page extraction

/// Links in the "See also" section are SeeAlso, the rest LinksTo.
/// Links to the page itself are dropped after redirect resolution.
/// Returns (deduplicated edges, unresolved link count).
fn process_article_edges(
    text: &str,
    page_id: u32,
    index: &WikiIndex,
    see_also: Option<std::ops::Range<usize>>,
) -> (Vec<(u32, EdgeType)>, u64) {
    let mut local_edges: Vec<(u32, EdgeType)> = Vec::with_capacity(16);
    let mut invalid_count = 0u64;

    for (link_start, target_title) in content::article_links(text) {
        let Some(target_id) = index.resolve_canonical(&target_title) else {
            invalid_count += 1;
            continue;
        };
        if target_id == page_id {
            continue;
        }
        let edge_type = match &see_also {
            Some(section) if section.contains(&link_start) => EdgeType::SeeAlso,
            _ => EdgeType::LinksTo,
        };
        local_edges.push((target_id, edge_type));
    }

    local_edges.sort_unstable();
    local_edges.dedup();
    (local_edges, invalid_count)
}

/// Everything one article adds to the CSVs, worked out without touching any file.
/// Names are deduped within the article; the writer decides whether one is new to the run.
struct ArticleRows {
    id: u32,
    title: String,
    edges: Vec<(u32, EdgeType)>,
    invalid_links: u64,
    categories: Vec<String>,
    images: Vec<String>,
    external_links: Vec<String>,
    infoboxes: u64,
}

impl ArticleRows {
    /// For a page with no `<text>`
    fn node_only(id: u32, title: String) -> Self {
        Self {
            id,
            title,
            edges: Vec::new(),
            invalid_links: 0,
            categories: Vec::new(),
            images: Vec::new(),
            external_links: Vec::new(),
            infoboxes: 0,
        }
    }
}

enum Content {
    Blob(ArticleBlob),
    NoText,
}

struct ExtractedArticle {
    rows: ArticleRows,
    content: Content,
}

/// A line of `content.jsonl` (no newline)
enum ContentLine {
    Json(Vec<u8>),
    NoText,
}

struct ProcessedArticle {
    rows: ArticleRows,
    content: ContentLine,
}

fn owned(names: Vec<Cow<'_, str>>) -> Vec<String> {
    names.into_iter().map(Cow::into_owned).collect()
}

/// Writes nothing. The caller passes only `PageType::Article` pages.
fn extract_article(page: WikiPage, index: &WikiIndex) -> ExtractedArticle {
    let Some(text) = page.text else {
        return ExtractedArticle {
            rows: ArticleRows::node_only(page.id, page.title),
            content: Content::NoText,
        };
    };
    let (edges, invalid_links) = process_article_edges(
        &text,
        page.id,
        index,
        content::see_also_section_range(&text),
    );
    let categories = owned(content::extract_categories(&text));
    let infoboxes = infobox::extract_infoboxes(&text);
    let rows = ArticleRows {
        id: page.id,
        title: page.title.clone(),
        edges,
        invalid_links,
        categories: categories.clone(),
        images: owned(content::extract_images(&text)),
        external_links: owned(content::extract_external_links(&text)),
        infoboxes: infoboxes.len() as u64,
    };
    let blob = ArticleBlob {
        id: page.id,
        title: page.title,
        abstract_text: content::extract_abstract(&text),
        categories,
        infoboxes,
        sections: content::extract_sections(&text),
        timestamp: page.timestamp,
        is_disambiguation: content::is_disambiguation(&text),
    };
    ExtractedArticle {
        rows,
        content: Content::Blob(blob),
    }
}

/// How many of an article's names were new to the run
struct NewNames {
    categories: u64,
    images: u64,
    external_links: u64,
}

fn count_article(stats: &ExtractionStats, rows: &ArticleRows, new: NewNames) {
    let see_also = rows
        .edges
        .iter()
        .filter(|(_, edge_type)| *edge_type == EdgeType::SeeAlso)
        .count() as u64;
    stats.inc_articles();
    stats.add_edges(rows.edges.len() as u64 - see_also);
    stats.add_see_also_edges(see_also);
    stats.add_invalid_links(rows.invalid_links);
    stats.add_categories(new.categories);
    stats.add_category_edges(rows.categories.len() as u64);
    stats.add_images(new.images);
    stats.add_external_links(new.external_links);
    stats.add_infoboxes(rows.infoboxes);
}

fn process_article(page: WikiPage, index: &WikiIndex) -> Result<ProcessedArticle> {
    let ExtractedArticle { rows, content } = extract_article(page, index);
    let line = match content {
        Content::Blob(blob) => ContentLine::Json(
            serde_json::to_vec(&blob)
                .with_context(|| format!("Failed to serialize the blob of page {}", blob.id))?,
        ),
        Content::NoText => ContentLine::NoText,
    };
    Ok(ProcessedArticle {
        rows,
        content: line,
    })
}

fn process_chunk(
    pages: Vec<WikiPage>,
    index: &WikiIndex,
    after: AfterChunk,
) -> Result<ProcessedChunk> {
    let articles = pages
        .into_par_iter()
        .filter(|page| page.page_type == PageType::Article)
        .map(|page| process_article(page, index))
        .collect::<Result<_>>()?;
    Ok(ProcessedChunk { articles, after })
}

// Reading the dump in chunks

/// The dump as page chunks, in dump order.
// Only one exists per run, so the variant size gap costs nothing.
#[allow(clippy::large_enum_variant)]
enum PageSource<'a> {
    Sequential {
        reader: WikiReader,
        pages_read: u64,
    },
    Multistream {
        dump_path: &'a str,
        ranges: &'a [StreamRange],
        next_stream: usize,
    },
}

impl<'a> PageSource<'a> {
    fn open(dump_path: &'a str, reading: Reading<'a>, resume: Option<ResumePoint>) -> Result<Self> {
        match (reading, resume) {
            (Reading::Multistream(ranges), None) => Ok(Self::Multistream {
                dump_path,
                ranges,
                next_stream: 0,
            }),
            (Reading::Multistream(ranges), Some(ResumePoint::AfterStreams(done))) => {
                Ok(Self::Multistream {
                    dump_path,
                    ranges,
                    next_stream: done,
                })
            }
            (Reading::Sequential, resume) => {
                let skip = match resume {
                    None => 0,
                    Some(ResumePoint::AfterPages(done)) => done,
                    Some(ResumePoint::AfterStreams(other)) => {
                        anyhow::bail!("Cannot resume a standard dump from {other:?}")
                    }
                };
                let mut reader = WikiReader::new(dump_path, false)
                    .with_context(|| format!("Failed to open wiki dump: {dump_path}"))?;
                if skip > 0 {
                    info!(
                        pages = skip,
                        "Skipping pages finished before the checkpoint"
                    );
                    let skipped = reader.by_ref().take(skip as usize).count() as u64;
                    ensure!(
                        skipped == skip,
                        "The dump ended after {skipped} pages, before the checkpoint at {skip}"
                    );
                }
                Ok(Self::Sequential {
                    reader,
                    pages_read: skip,
                })
            }
            (Reading::Multistream(_), Some(ResumePoint::AfterPages(other))) => {
                anyhow::bail!("Cannot resume a multistream dump from {other:?}")
            }
        }
    }

    /// About `chunk_pages` pages, or `None` at the end.
    fn next_chunk(&mut self, chunk_pages: usize) -> Result<Option<Vec<WikiPage>>> {
        match self {
            Self::Sequential { reader, pages_read } => {
                let chunk: Vec<WikiPage> = reader.by_ref().take(chunk_pages).collect();
                *pages_read += chunk.len() as u64;
                Ok((!chunk.is_empty()).then_some(chunk))
            }
            Self::Multistream {
                dump_path,
                ranges,
                next_stream,
            } => {
                if *next_stream >= ranges.len() {
                    return Ok(None);
                }
                let streams = (chunk_pages / PAGES_PER_STREAM).max(1);
                let end = (*next_stream + streams).min(ranges.len());
                let pages =
                    multistream::parse_streams(dump_path, &ranges[*next_stream..end], false)?;
                *next_stream = end;
                Ok(Some(pages))
            }
        }
    }

    /// Just after the last chunk returned.
    fn position(&self) -> ResumePoint {
        match self {
            Self::Sequential { pages_read, .. } => ResumePoint::AfterPages(*pages_read),
            Self::Multistream { next_stream, .. } => ResumePoint::AfterStreams(*next_stream),
        }
    }

    fn finish(self) -> Result<()> {
        match self {
            Self::Sequential { reader, .. } => reader.finish(),
            Self::Multistream { .. } => Ok(()),
        }
    }
}

/// Returns `true` once the limit is reached.
fn apply_limit(pages: &mut Vec<WikiPage>, limit: Option<u64>, pages_read: u64) -> bool {
    let Some(limit) = limit else {
        return false;
    };
    let remaining = limit.saturating_sub(pages_read) as usize;
    if pages.len() >= remaining {
        pages.truncate(remaining);
        true
    } else {
        false
    }
}

// Running the pass

#[derive(Debug, Clone)]
pub struct ExtractionConfig<'a> {
    pub input_path: &'a str,
    pub output_dir: &'a str,
    pub index: &'a WikiIndex,
    pub limit: Option<u64>,
    pub chunk_pages: u32,
    pub mode: ExtractMode,
    pub reading: Reading<'a>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExtractionEnd {
    Completed,
    /// Stopped after a finished chunk, so the run can be resumed.
    Cancelled,
}

pub fn run_extraction(config: &ExtractionConfig) -> Result<ExtractionStats> {
    let stats = Arc::new(ExtractionStats::new());
    let cancel = Arc::new(AtomicBool::new(false));
    run_extraction_with_stats(config, Arc::clone(&stats), cancel, false)?;
    Ok(stats.snapshot())
}

fn after_chunk(limit_reached: bool, point: ResumePoint, pages_read: u64) -> AfterChunk {
    if limit_reached {
        AfterChunk::NoCheckpoint
    } else {
        AfterChunk::Checkpoint { point, pages_read }
    }
}

fn report_progress(progress: &ProgressBar, stats: &ExtractionStats) {
    progress.set_message(format!(
        "Extracting: {} articles, {} edges, {} blobs",
        stats.articles(),
        stats.edges(),
        stats.blobs()
    ));
}

/// Checks `cancel` between chunks.
pub fn run_extraction_with_stats(
    config: &ExtractionConfig,
    stats: Arc<ExtractionStats>,
    cancel: Arc<AtomicBool>,
    hide_progress: bool,
) -> Result<ExtractionEnd> {
    let output_dir = config.output_dir;

    if let ExtractMode::Resume { checkpoint, .. } = &config.mode {
        stats.restore_from(&checkpoint.stats);
        info!(
            resume_point = ?checkpoint.resume_point,
            articles = stats.articles(),
            "Resuming from checkpoint"
        );
    }

    if matches!(&config.mode, ExtractMode::DryRun) {
        info!("Dry run mode - no files will be written");
    } else {
        prepare_output_dir(output_dir)?;
        remove_stale_derived(output_dir)?;
    }
    if let ExtractMode::Resume { checkpoint, .. } = &config.mode {
        truncate_to_checkpoint(output_dir, &checkpoint.file_lengths)?;
    }

    let mut files = OutputFiles::open(output_dir, &config.mode)?;

    info!("Starting extraction from: {}", config.input_path);
    if let Reading::Multistream(ranges) = config.reading {
        info!(
            streams = ranges.len(),
            "Using multistream parallel extraction"
        );
    }
    let resume_point = match &config.mode {
        ExtractMode::Resume { checkpoint, .. } => Some(checkpoint.resume_point),
        ExtractMode::Fresh { .. } | ExtractMode::DryRun => None,
    };
    let mut source = PageSource::open(config.input_path, config.reading, resume_point)?;
    let chunk_pages = config.chunk_pages.max(1) as usize;
    let mut pages_read = match &config.mode {
        ExtractMode::Resume { checkpoint, .. } => checkpoint.pages_read,
        ExtractMode::Fresh { .. } | ExtractMode::DryRun => 0,
    };
    let progress = progress_bar(hide_progress);

    let mut chunk = source.next_chunk(chunk_pages)?;
    // The chunk processed in the last pass, written during this one.
    let mut unwritten: Option<ProcessedChunk> = None;
    let end = loop {
        let Some(mut pages) = chunk else {
            break ExtractionEnd::Completed;
        };
        if cancel.load(Ordering::Acquire) {
            break ExtractionEnd::Cancelled;
        }
        let limit_reached = apply_limit(&mut pages, config.limit, pages_read);
        pages_read += pages.len() as u64;
        let after = after_chunk(limit_reached, source.position(), pages_read);
        let to_write = unwritten.take();

        // Read the next chunk, process this one and write the last, all at once.
        let (next, (processed, written)) = rayon::join(
            || match limit_reached {
                true => Ok(None),
                false => source.next_chunk(chunk_pages),
            },
            || {
                rayon::join(
                    || process_chunk(pages, config.index, after),
                    || match to_write {
                        Some(done) => write_chunk(&mut files, done, &config.mode, &stats),
                        None => Ok(()),
                    },
                )
            },
        );
        written?;
        unwritten = Some(processed?);
        report_progress(&progress, &stats);
        chunk = next?;
    };
    if let Some(last) = unwritten {
        write_chunk(&mut files, last, &config.mode, &stats)?;
    }

    progress.finish_and_clear();
    files.flush()?;
    if end == ExtractionEnd::Completed {
        source.finish()?;
    }

    info!(
        articles = stats.articles(),
        edges = stats.edges(),
        blobs = stats.blobs(),
        invalid_links = stats.invalid(),
        categories = stats.categories(),
        infoboxes = stats.infoboxes(),
        ended = ?end,
        "Extraction finished"
    );
    Ok(end)
}

fn prepare_output_dir(output_dir: &str) -> Result<()> {
    let output_path = Path::new(output_dir);
    fs::create_dir_all(output_path)
        .with_context(|| format!("Failed to create output directory: {}", output_dir))?;

    let test_file = output_path.join(".write_test");
    fs::write(&test_file, "test")
        .with_context(|| format!("Output directory is not writable: {}", output_dir))?;
    fs::remove_file(&test_file).ok();
    Ok(())
}

/// A resumed run appends to `content.jsonl`, so these are stale after a resume too.
fn remove_stale_derived(output_dir: &str) -> Result<()> {
    for name in DERIVED_FILES {
        let path = Path::new(output_dir).join(name);
        if path.exists() {
            info!(path = %path.display(), "Removing a derived file from an earlier run");
            fs::remove_file(&path)
                .with_context(|| format!("Failed to remove stale {}", path.display()))?;
        }
    }
    Ok(())
}

fn progress_bar(hidden: bool) -> ProgressBar {
    if hidden {
        return ProgressBar::hidden();
    }
    let pb = ProgressBar::new_spinner();
    pb.set_style(
        indicatif::ProgressStyle::default_spinner()
            .template("{spinner:.cyan} {msg}")
            .expect("valid progress template"),
    );
    pb.enable_steady_tick(std::time::Duration::from_millis(100));
    pb
}

// The whole `extract` command

/// What the job asks the pass to do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobMode {
    DryRun,
    Fresh,
    Resume,
}

/// Where the multistream index comes from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IndexChoice {
    Detect,
    At(String),
}

/// Shared by the CLI and the TUI so they cannot drift apart.
#[derive(Debug, Clone)]
pub struct ExtractJob {
    pub input: String,
    pub output: String,
    pub limit: Option<u64>,
    pub mode: JobMode,
    pub no_cache: bool,
    pub clean: bool,
    pub checkpoint_interval: u32,
    pub multistream_index: IndexChoice,
}

#[derive(Debug, Clone, Copy)]
pub struct ExtractReport {
    pub end: ExtractionEnd,
    pub indexing_secs: f64,
    pub extraction_secs: f64,
}

/// The checkpoint is cleared only when the run completes.
pub fn run_extract_job(
    job: &ExtractJob,
    stats: Arc<ExtractionStats>,
    cancel: Arc<AtomicBool>,
    hide_progress: bool,
) -> Result<ExtractReport> {
    if job.clean && Path::new(&job.output).exists() {
        info!("Cleaning output directory: {}", job.output);
        fs::remove_dir_all(&job.output)
            .with_context(|| format!("Failed to clean output directory: {}", job.output))?;
    }
    fs::create_dir_all(&job.output)
        .with_context(|| format!("Failed to create output directory: {}", job.output))?;

    let index_path = match &job.multistream_index {
        IndexChoice::At(path) => Some(path.clone()),
        IndexChoice::Detect => multistream::detect_index_path(&job.input),
    };
    let ranges = match &index_path {
        Some(path) => {
            info!(index = %path, "Using multistream parallel parsing");
            Some(multistream::parse_multistream_index(path, &job.input)?)
        }
        None => None,
    };
    let reading = match ranges.as_deref() {
        Some(ranges) => Reading::Multistream(ranges),
        None => Reading::Sequential,
    };

    let start_indexing = Instant::now();
    let index = load_or_build_index(job, reading)?;
    let indexing_secs = start_indexing.elapsed().as_secs_f64();
    info!(duration_secs = indexing_secs, "Indexing complete");

    let identity = RunIdentity::of(&job.input, &job.output, ranges.is_some())?;
    let checkpoint = match job.mode {
        JobMode::Resume if !job.clean => match checkpoint::load_if_valid(&identity)? {
            checkpoint::CheckpointLoad::Valid(checkpoint) => Some(checkpoint),
            outcome => {
                info!(
                    reason = outcome.reason(),
                    "No usable checkpoint; starting fresh"
                );
                None
            }
        },
        _ => None,
    };

    if cancel.load(Ordering::Acquire) {
        return Ok(ExtractReport {
            end: ExtractionEnd::Cancelled,
            indexing_secs,
            extraction_secs: 0.0,
        });
    }

    let mode = match job.mode {
        JobMode::DryRun => ExtractMode::DryRun,
        JobMode::Fresh | JobMode::Resume => {
            let checkpoint_mgr = CheckpointManager::new(identity);
            match checkpoint {
                Some(checkpoint) => ExtractMode::Resume {
                    checkpoint,
                    checkpoint_mgr,
                },
                None => ExtractMode::Fresh { checkpoint_mgr },
            }
        }
    };

    let start_extracting = Instant::now();
    let config = ExtractionConfig {
        input_path: &job.input,
        output_dir: &job.output,
        index: &index,
        limit: job.limit,
        chunk_pages: job.checkpoint_interval,
        mode,
        reading,
    };
    let end = run_extraction_with_stats(&config, stats, cancel, hide_progress)?;
    let extraction_secs = start_extracting.elapsed().as_secs_f64();

    if end == ExtractionEnd::Completed {
        match &config.mode {
            ExtractMode::Fresh { checkpoint_mgr } | ExtractMode::Resume { checkpoint_mgr, .. } => {
                checkpoint_mgr.clear()?
            }
            ExtractMode::DryRun => {}
        }
    }

    Ok(ExtractReport {
        end,
        indexing_secs,
        extraction_secs,
    })
}

fn load_or_build_index(job: &ExtractJob, reading: Reading<'_>) -> Result<WikiIndex> {
    let cache_path = cache::cache_path(&job.output);
    if job.no_cache {
        info!("Cache disabled, building fresh index");
    } else {
        match cache::try_load_index(&cache_path, &job.input)? {
            cache::CacheLoad::Loaded(index) => return Ok(index),
            outcome => info!(reason = outcome.reason(), "Building index"),
        }
    }

    let index = match reading {
        Reading::Multistream(ranges) => WikiIndex::build_multistream(&job.input, ranges)?,
        Reading::Sequential => WikiIndex::build(&job.input)?,
    };
    if job.mode != JobMode::DryRun
        && let Err(e) = cache::save_index(&index, &job.input, &job.output)
    {
        warn!(error = %e, "Failed to save index cache");
    }
    Ok(index)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::content::LINK_REGEX;

    #[test]
    fn link_regex_simple_link() {
        let caps: Vec<_> = LINK_REGEX.captures_iter("See [[Rust]]").collect();
        assert_eq!(caps.len(), 1);
        assert_eq!(&caps[0][1], "Rust");
    }

    #[test]
    fn link_regex_piped_link() {
        let caps: Vec<_> = LINK_REGEX
            .captures_iter("See [[Rust (programming language)|Rust]]")
            .collect();
        assert_eq!(caps.len(), 1);
        assert_eq!(&caps[0][1], "Rust (programming language)");
    }

    #[test]
    fn link_regex_multiple_links() {
        let text = "[[Rust]] and [[Python]] are languages.";
        let targets: Vec<&str> = LINK_REGEX
            .captures_iter(text)
            .map(|c| c.get(1).unwrap().as_str())
            .collect();
        assert_eq!(targets, vec!["Rust", "Python"]);
    }

    #[test]
    fn link_regex_no_links() {
        let caps: Vec<_> = LINK_REGEX.captures_iter("No links here").collect();
        assert!(caps.is_empty());
    }

    #[test]
    fn link_regex_link_with_spaces() {
        let caps: Vec<_> = LINK_REGEX
            .captures_iter("[[United States of America]]")
            .collect();
        assert_eq!(caps.len(), 1);
        assert_eq!(&caps[0][1], "United States of America");
    }

    #[test]
    fn link_regex_link_with_parentheses() {
        let caps: Vec<_> = LINK_REGEX.captures_iter("[[Mercury (planet)]]").collect();
        assert_eq!(caps.len(), 1);
        assert_eq!(&caps[0][1], "Mercury (planet)");
    }

    #[test]
    fn link_regex_adjacent_links() {
        let text = "[[A]][[B]][[C]]";
        let targets: Vec<&str> = LINK_REGEX
            .captures_iter(text)
            .map(|c| c.get(1).unwrap().as_str())
            .collect();
        assert_eq!(targets, vec!["A", "B", "C"]);
    }

    #[test]
    fn link_regex_ignores_single_brackets() {
        let caps: Vec<_> = LINK_REGEX.captures_iter("[not a link]").collect();
        assert!(caps.is_empty());
    }

    #[test]
    fn link_regex_empty_brackets() {
        let caps: Vec<_> = LINK_REGEX.captures_iter("[[]]").collect();
        assert!(caps.is_empty());
    }

    fn edges_index() -> WikiIndex {
        let articles = [("Rust", 1u32), ("United States", 2), ("Python", 3)]
            .into_iter()
            .map(|(t, id)| (t.to_string(), id))
            .collect();
        WikiIndex::new(articles, Default::default())
    }

    fn edges_of(text: &str) -> (Vec<(u32, EdgeType)>, u64) {
        edges_of_for(99, text)
    }

    fn edges_of_for(page_id: u32, text: &str) -> (Vec<(u32, EdgeType)>, u64) {
        process_article_edges(
            text,
            page_id,
            &edges_index(),
            content::see_also_section_range(text),
        )
    }

    #[test]
    fn edges_drop_self_links_after_redirects() {
        let (edges, invalid) = edges_of_for(1, "[[Rust]] [[Python]]");
        assert_eq!(edges, vec![(3, EdgeType::LinksTo)]);
        assert_eq!(invalid, 0);
    }

    #[test]
    fn edges_drop_redirects_that_resolve_to_the_page_itself() {
        let articles = [("Rust", 1u32), ("Python", 3)]
            .into_iter()
            .map(|(t, id)| (t.to_string(), id))
            .collect();
        let mut redirects = rustc_hash::FxHashMap::default();
        redirects.insert("Redirect to Rust".to_string(), "Rust".to_string());
        let index = WikiIndex::new(articles, redirects);
        let (edges, invalid) = process_article_edges(
            "[[Redirect to Rust]] [[Python]]",
            1,
            &index,
            content::see_also_section_range(""),
        );
        assert_eq!(edges, vec![(3, EdgeType::LinksTo)]);
        assert_eq!(invalid, 0);
    }

    #[test]
    fn edges_resolve_mediawiki_spellings() {
        let (edges, invalid) = edges_of("[[rust]] [[United_States]] [[ Python ]] [[Rust#History]]");
        assert_eq!(
            edges,
            vec![
                (1, EdgeType::LinksTo),
                (2, EdgeType::LinksTo),
                (3, EdgeType::LinksTo)
            ]
        );
        assert_eq!(invalid, 0);
    }

    #[test]
    fn edges_skip_namespace_links_in_any_case() {
        let (edges, invalid) =
            edges_of("[[Category:Rust]] [[category:Rust]] [[:Category:Rust]] [[File:Rust.png]]");
        assert!(edges.is_empty());
        assert_eq!(invalid, 0);
    }

    #[test]
    fn edges_after_see_also_section_are_links_to() {
        let text = "[[Rust]]\n== See also ==\n* [[Python]]\n== References ==\n[[United States]]";
        let (edges, _) = edges_of(text);
        assert_eq!(
            edges,
            vec![
                (1, EdgeType::LinksTo),
                (2, EdgeType::LinksTo),
                (3, EdgeType::SeeAlso)
            ]
        );
    }

    fn page(id: u32) -> WikiPage {
        WikiPage {
            id,
            title: format!("P{id}"),
            page_type: PageType::Article,
            text: None,
            timestamp: None,
        }
    }

    #[test]
    fn apply_limit_cuts_the_chunk_that_crosses_it() {
        let mut pages: Vec<_> = (1..=10).map(page).collect();
        assert!(apply_limit(&mut pages, Some(25), 20));
        assert_eq!(pages.len(), 5);
    }

    #[test]
    fn apply_limit_leaves_chunks_below_it() {
        let mut pages: Vec<_> = (1..=10).map(page).collect();
        assert!(!apply_limit(&mut pages, Some(25), 0));
        assert_eq!(pages.len(), 10);
        assert!(!apply_limit(&mut pages, None, 1_000));
    }

    #[test]
    fn truncate_to_checkpoint_discards_rows_after_it() {
        let dir = tempfile::TempDir::new().unwrap();
        let out = dir.path().to_str().unwrap();
        fs::write(dir.path().join("nodes.csv"), "header\nrow1\nrow2 partial").unwrap();

        truncate_to_checkpoint(out, &[("nodes.csv".to_string(), 12)]).unwrap();

        assert_eq!(
            fs::read_to_string(dir.path().join("nodes.csv")).unwrap(),
            "header\nrow1\n"
        );
    }

    #[test]
    fn truncate_to_checkpoint_rejects_a_shorter_file() {
        let dir = tempfile::TempDir::new().unwrap();
        let out = dir.path().to_str().unwrap();
        fs::write(dir.path().join("nodes.csv"), "head").unwrap();
        assert!(truncate_to_checkpoint(out, &[("nodes.csv".to_string(), 12)]).is_err());
    }

    #[test]
    fn extract_article_works_out_rows_and_blob() {
        let page = WikiPage {
            text: Some(
                "[[rust]] [[Nowhere]] [[Category:Crabs]] [[Category:Crabs]] \
                 [[File:Ferris.png|thumb]] [https://rustacean.net site]"
                    .to_string(),
            ),
            ..page(9)
        };
        let article = extract_article(page, &edges_index());
        assert_eq!(article.rows.edges, vec![(1, EdgeType::LinksTo)]);
        assert_eq!(article.rows.invalid_links, 1);
        assert_eq!(article.rows.categories, vec!["Crabs"]);
        assert_eq!(article.rows.images, vec!["Ferris.png"]);
        assert_eq!(article.rows.external_links, vec!["https://rustacean.net"]);
        match article.content {
            Content::Blob(blob) => assert_eq!(blob.title, "P9"),
            Content::NoText => panic!("a page with text gets a blob"),
        }
    }

    #[test]
    fn an_article_without_text_is_a_node_and_no_blob() {
        let article = extract_article(page(5), &edges_index());
        assert_eq!(article.rows.title, "P5");
        assert!(article.rows.edges.is_empty());
        assert!(matches!(article.content, Content::NoText));
    }
}
