# AGENTS.md

This file provides guidance to coding agents when working with code in this repository.

## Project Overview

Dedalus is a Rust pipeline that turns a compressed Wikipedia XML dump (`.xml.bz2`) into graph data.
It writes nodes, edges, categories, images and external links as CSV files, and article content as one JSON line per article in `content.jsonl`.
It computes PageRank, label-propagation communities and degree into `analytics.csv`, flattens infoboxes into two infobox CSVs, and loads all of it into a single DuckDB file.
With a multistream dump and its index file, both the indexing and extraction passes decompress and parse bz2 streams in parallel across every core.

## Build & Optimization

The project targets Apple Silicon.
`.cargo/config.toml` sets `target-cpu=native` (NEON SIMD) and points the DuckDB build at Homebrew:

```toml
[build]
rustflags = ["-C", "target-cpu=native"]

[env]
DUCKDB_LIB_DIR = "/opt/homebrew/opt/duckdb/lib"
DUCKDB_INCLUDE_DIR = "/opt/homebrew/opt/duckdb/include"
```

The release profile lives only in `Cargo.toml`:

```toml
[profile.release]
opt-level = 3
codegen-units = 1
lto = true
panic = 'abort'
overflow-checks = false
strip = true
```

`panic = 'abort'` means a panic in any worker ends the whole run, not one page.
Always build with `cargo build --release` for real runs.

### DuckDB Linking

The `duckdb` crate links Homebrew's `libduckdb.dylib` (`brew install duckdb`), which keeps builds fast.
The crate version must match the library: crate `1.20000.x` wraps DuckDB 2.0.x, so a `brew upgrade` to a new DuckDB minor version needs a matching crate bump.
CI does not use Homebrew.
The `.github/actions/duckdb` action downloads DuckDB's prebuilt library for the runner (macOS arm64 or Linux x86-64) and checks its SHA-256.
It then sets `DUCKDB_LIB_DIR`, `DUCKDB_INCLUDE_DIR` and `LD_LIBRARY_PATH`, which override `[env]`.
On macOS it also rewrites the library's install name to an absolute path and re-signs it, since SIP strips `DYLD_*` variables before they reach the test binaries.
Its `VERSION` and digests move with the crate; Dependabot is told to leave `duckdb` alone for that reason.
Nothing compiles DuckDB from source.

### Build Commands

Every check is a recipe in the `justfile`; the pre-push hook and CI call the recipes, so the commands are written once.

```bash
cargo build --release                 # Optimized binary
just lint                             # fmt --check, clippy -D warnings, cargo machete
just test                             # nextest, then doc tests
just deny                             # Advisories, licenses, bans, sources (deny.toml)
just msrv                             # Builds on rust-version from Cargo.toml
just smoke                            # Release binary through the whole pipeline on tests/fixtures/smoke.xml
just pre-push                         # lint, deny, test
git config core.hooksPath .githooks   # Run `just pre-push` before every push
```

The tools: `brew install just` and `cargo install --locked cargo-nextest cargo-deny cargo-machete`.

CI (`.github/workflows/ci.yml`) runs lint, deny and MSRV on Linux, tests on both macOS arm64 and Linux x86-64, and the smoke run on macOS.
It also runs every Monday, since advisories, stable Rust and runner images change without a commit.
Dependabot (`.github/dependabot.yml`) keeps the SHA-pinned actions and `Cargo.lock` current.

The binary uses `mimalloc` as the global allocator.

## Running

Subcommands: `download`, `extract`, `analytics`, `infoboxes`, `load`, `pipeline`, `stats`, and `tui`.

### Download

```bash
dedalus download -o ~/models [--date 20261101] [--mirror <url>]
```

Fetches one dated multistream dump and its index from `enwiki/<date>/`, with the date taken from `latest/` when `--date` is absent.
Each file resumes from `<name>.part` and gets its final, dated name only once its SHA-1 matches Wikimedia's list.

### Pipeline (Recommended)

Runs extract, then analytics, then infoboxes, then the DuckDB load.

```bash
dedalus pipeline -i <path-to-dump.xml.bz2> -o <output-directory>
```

**Pipeline flags:**
- `-i` / `--input`: path to the `.xml.bz2` dump (required)
- `-o` / `--output`: output directory (required)
- `--limit`: stop after this many pages (exact, and stops reading the dump)
- `--checkpoint-interval`: pages per extraction chunk; a checkpoint is saved after each (default 10000)
- `--resume`: resume extraction from the last checkpoint
- `--no-cache`: rebuild the index instead of loading `index.cache`
- `--clean`: clear existing checkpoint and outputs first
- `--no-analytics`: skip analytics
- `--no-infoboxes`: skip the infobox pass
- `--no-load`: skip the DuckDB load
- `--db-path`: DuckDB file, relative to the output directory (default `wikipedia.duckdb`); always replaced by `pipeline`
- `--multistream-index`: multistream index file (auto-detected from the dump's name)

### Extract

```bash
dedalus extract -i <path-to-dump.xml.bz2> -o <output-directory>
```

Takes the extraction flags above (`--limit`, `--checkpoint-interval`, `--resume`, `--no-cache`, `--clean`, `--multistream-index`) plus `--dry-run`, which writes no output files; `--clean` still removes the output directory.

### Analytics

```bash
dedalus analytics -o <output-directory> [--pagerank-iterations 20] [--damping 0.85]
```

Needs the CSVs from extract.
Builds a CSR graph from LINKS_TO edges only, computes PageRank, label propagation and in plus out degree, and writes `analytics.csv` (`id:ID`, `pagerank:double`, `community:long`, `degree:int`).

### Infoboxes

```bash
dedalus infoboxes -i <path-to-dump.xml.bz2> -o <output-directory>
```

Needs `content.jsonl`, `nodes.csv` and `index.cache` from extract; `-i` must name the dump exactly as `extract` was given it, since the cache is checked against it.
Writes `infobox_fields.csv` (one row per field, with `box_idx` and `field_idx` positions and normalized type and key) and `infobox_field_targets.csv` (one row per article link in a field value, `dst` resolved through redirects, or empty when the target is not an article).
Each CSV is written atomically from its own read of `content.jsonl`, in line order, so the output is byte-identical at any thread count.
Any extraction, fresh or resumed, deletes both CSVs and `analytics.csv`.

### Load

```bash
dedalus load -o <output-directory> [--db-path wikipedia.duckdb] [--clean]
```

Needs the CSVs from extract.
Creates one DuckDB table per CSV (`articles`, `links`, `categories`, `article_categories`, `images`, `article_images`, `external_links`, `article_external_links`), `article_content` from `content.jsonl`, `infobox_fields` and `infobox_field_targets` when both infobox CSVs exist (refusing when only one does), `analytics` when `analytics.csv` exists, and the `article_meta` view (`article_id`, `timestamp`, `is_disambiguation`) over `article_content`.
Refuses to replace an existing database without `--clean`.

### Stats and TUI

`dedalus stats -o <dir>` shows CSV sizes, the size of `content.jsonl`, the DuckDB file size and total disk usage.
`dedalus tui` opens a form per operation (Extract, Analytics, Infoboxes, Load) with live stats and a scrolling log.

### Global Flags

- `-v` / `--verbose`: `-v` INFO, `-vv` DEBUG, `-vvv` TRACE (default WARN)

### Typical Workflows

```bash
# Full pipeline
dedalus pipeline -i enwiki-latest-pages-articles-multistream.xml.bz2 -o output/ -v

# Small test run
dedalus pipeline -i enwiki-latest-pages-articles-multistream.xml.bz2 -o output/ --limit 10000 -v

# CSVs only
dedalus pipeline -i enwiki-latest-pages-articles-multistream.xml.bz2 -o output/ --no-load -v

# Step by step
dedalus extract -i enwiki-latest-pages-articles-multistream.xml.bz2 -o output/ -v
dedalus analytics -o output/
dedalus infoboxes -i enwiki-latest-pages-articles-multistream.xml.bz2 -o output/
dedalus load -o output/ --clean

# Resume an interrupted extraction
dedalus extract -i enwiki-latest-pages-articles-multistream.xml.bz2 -o output/ --resume -v
```

## Architecture

### Multi-Pass Pipeline

1. **Index** (`index.rs`): builds the title-to-id map (`FxHashMap`, pre-sized for 8M articles) and the redirect table without reading article text (`skip_text`).
   With a multistream dump, `build_multistream()` parses streams in parallel and merges the results.
2. **Extract** (`extract.rs`): reads the dump again in ordered chunks of `--checkpoint-interval` pages and processes each chunk's pages in parallel with rayon.
   One writer appends the rows in dump order; chunk N is written while chunk N+1 is processed and chunk N+2 is read.
   After each chunk is written, every CSV is flushed and a checkpoint is saved.
3. **Analytics** (`analytics.rs`): CSR graph, PageRank, label propagation, degree, written to `analytics.csv`.
4. **Infoboxes** (`infobox_tables.rs`): reads `content.jsonl` and writes `infobox_fields.csv` and `infobox_field_targets.csv`.
5. **Load** (`load.rs`): copies the CSVs, `content.jsonl` and `analytics.csv` into DuckDB.

The CSVs are the hand-off between passes; the DuckDB file is a queryable copy of them.

### Core Modules

- **`main.rs`**: CLI entry point (`clap` subcommands), `tracing` setup, `mimalloc` allocator.
- **`download.rs`**: `run_download` reads the release from the SHA-1 list (`release_from_checksums`), then fetches the index and the dump through `fetch_verified`: Range resumes into `.part`, mirror fallback, and a rename only after the SHA-1 matches.
- **`parser.rs`**: `PageParser<R>`, a streaming `quick-xml` state machine implementing `Iterator<Item = WikiPage>`; per-page state is reset on every `<page>`, and a parse error is recorded rather than ending the stream silently.
  `WikiReader` wraps it with bz2 decompression, using `lbzip2` or `pbzip2` from `PATH` when present; `WikiReader::finish` fails on a parser error or a nonzero decompressor exit, and kills the child if reading stopped early.
- **`multistream.rs`**: parses the multistream index into `StreamRange`s (offsets must increase and lie inside the dump), parses one stream (`parse_stream`, a positioned read on a dump handle shared by every thread, from `open_dump`) or a run of streams in dump order (`parse_streams`), and finds the index from the dump's name (`detect_index_path`).
- **`title.rs`**: `normalize_title` (MediaWiki canonical form: drop the `#anchor` and a leading `:`, `_` to space, collapse whitespace, uppercase the first character) and `is_namespace_link` (case-insensitive).
  The index stores and looks up titles in this form.
- **`index.rs`**: `WikiIndex`; `WikiIndex::new` follows every redirect chain once, up to `REDIRECT_MAX_DEPTH` (5) hops, and keeps each redirect's final page id (unresolvable redirects are dropped).
  `resolve_id` normalizes the title and makes at most two hash lookups; `resolve_canonical` skips the normalizing for a title already in canonical form.
- **`extract.rs`**: `extract_article` (one page into `ArticleRows` and a blob, pure), `process_chunk` (a chunk's rows and serialized blobs, in dump order), `OutputFiles` (the one writer, which also appends each blob to `content.jsonl`; `EntityFiles` dedupes category, image and external link nodes with an `FxHashSet`), `write_chunk` (appends, counts, flushes, saves the checkpoint), `PageSource` (sequential or multistream chunks), `run_extraction_with_stats` (returns `ExtractionEnd::Completed` or `Cancelled`), and `run_extract_job`, the shared entry point for the CLI and the TUI.
  Outputs `nodes`, `edges` (LINKS_TO or SEE_ALSO), `categories`, `article_categories`, `image_nodes`, `article_images`, `external_link_nodes`, `article_external_links` (each `.csv`) and `content.jsonl`.
  A fresh run overwrites the CSVs, and any run that writes removes `analytics.csv` and the infobox CSVs (`remove_stale_derived`).
- **`checkpoint.rs`**: `Checkpoint` holds the `RunIdentity` (input path, mtime, size, output dir, reading mode), a `ResumePoint` (`AfterPages` for sequential dumps, `AfterStreams` for multistream), pages read, the byte length of each CSV and of `content.jsonl`, and stats.
  On resume each CSV and `content.jsonl` is truncated back to its recorded length.
- **`atomic_file.rs`**: `write_atomically` writes `<path>.tmp`, flushes, syncs and renames.
- **`csv_util.rs`**: `CsvType` (`base_name`, `header`, `file_name`) and `require_csvs`, which analytics and load call first.
- **`analytics.rs`**: two-pass CSR build over LINKS_TO edges (duplicate node ids and edges to unknown pages are skipped and counted), PageRank in f64 with the rank of pages without outgoing links spread evenly, parallel synchronous label propagation (each node also votes for its own label, ties go to the smallest, every pass logs how many labels changed), degree, `analytics.csv`.
- **`infobox_tables.rs`**: `run_infoboxes` loads `index.cache` (refusing a missing or stale one) and the article ids from `nodes.csv`, then `write_rows` turns batches of `content.jsonl` lines into rows in parallel and writes them in line order through `write_atomically`; `field_rows` and `target_rows` build the rows, and `Resolver` keeps `dst` to ids in `nodes.csv`.
- **`load.rs`**: DuckDB `read_csv` per table with explicit column types (`read_json` for `content.jsonl`), the infobox pair when both CSVs exist, and the `article_meta` view; built in `<db>.tmp` and renamed.
- **`content.rs`**: regex and bracket-matching wikitext extraction: `article_links` (canonical article link titles, shared by `LINKS_TO` edges and infobox targets), `extract_abstract` (lead section as plain text), `extract_sections`, `see_also_section_range` (ends at the next level-2 heading), `extract_categories`, `extract_images`, `extract_external_links`, `is_disambiguation`, `strip_templates`.
- **`infobox.rs`**: brace-matching `{{Infobox ...}}` parser; fields split only at template and link depth zero; `normalize_infobox_type` and `normalize_key`.
- **`models.rs`**: `WikiPage`, `PageType`, `EdgeType`, `ArticleBlob` (empty fields skipped in JSON), `CONTENT_FILE`.
- **`stats.rs`**: `ExtractionStats`, atomic counters with checkpoint round-tripping.
- **`cache.rs`**: `index.cache` via `postcard`, validated against `CACHE_VERSION`, the input path, and the input's mtime and size.
- **`config.rs`**: constants: `REDIRECT_MAX_DEPTH` (5), `CHECKPOINT_INTERVAL` (10000), `PAGES_PER_STREAM` (100), `INFOBOX_BATCH_LINES` (10000), `CACHE_VERSION` (5), `CHECKPOINT_VERSION` (8), buffer sizes, `PAGERANK_ITERATIONS` (20), `PAGERANK_DAMPING` (0.85), `PAGERANK_EPSILON` (1e-6), `LABEL_PROPAGATION_MAX_ITERATIONS` (50).
- **`tui/`**: `ratatui` + `crossterm`.
  `mod.rs` runs the event loop and restores the terminal on exit and on panic; `app.rs` holds state and validation; `runner.rs` runs each operation on a worker thread that always reports completion, even after a panic; `ui.rs` draws forms, stats, the log and the done screen; `logging.rs` captures `tracing` output; `event.rs` polls input.

### Key Performance Patterns

- Streaming XML parsing; the dump is never held in memory.
- Multistream parallelism: each rayon worker seeks to its own bz2 stream, decompresses and parses it.
- Chunked parallel extraction with rayon; nested `rayon::join`s read chunk N+2, process chunk N+1 and write chunk N at once.
- One writer owns every CSV, so rows need no locks and come out in dump order.
- `FxHashSet`s in the writer for first-seen deduplication of categories, images and external links.
- Pre-sized `FxHashMap`s for the index (trusted input, so no DoS-resistant hashing needed).
- Atomic counters for stats.
- CSR graph for analytics, about 8 bytes per link.
- 128KB `BufWriter`s for the CSVs, 256KB read buffers for analytics.

## Dependencies

- `quick-xml`: streaming XML parsing
- `bzip2`: in-process bz2 decompression (external `lbzip2`/`pbzip2` preferred for standard dumps)
- `rayon`: data parallelism for extraction, PageRank and label propagation
- `clap`: CLI
- `csv`: CSV reading and writing
- `serde` / `serde_json`: JSON lines in `content.jsonl`
- `regex`: lazily compiled regexes
- `memchr`: fast template scanning
- `indicatif`: progress spinners
- `tracing` / `tracing-subscriber`: logging
- `anyhow`: errors with context
- `postcard`: index cache and checkpoints
- `rustc-hash`: `FxHashMap` / `FxHashSet`
- `duckdb`: DuckDB client (links Homebrew's library locally, DuckDB's prebuilt release in CI)
- `ratatui` / `crossterm`: TUI
- `mimalloc`: global allocator
- `ureq`: blocking HTTP for `download` (rustls, no gzip, so Range resumes stay byte-exact)
- `sha1`: dump verification

## Testing

`just pre-push` must pass before committing; CI adds `just msrv` and `just smoke`.

- **Unit tests**: inline in most modules (download, parser, multistream, title, index, extract, checkpoint, cache, atomic_file, stats, analytics, load, content, infobox, infobox_tables, models, tui/app, tui/ui).
- **`tests/integration_test.rs`**: parsing, indexing, exact edges, blobs and abstracts, one file per CSV type, byte-identical runs, dump order, byte-identical crash and resume, exact limits, a round trip from extract through analytics and load into DuckDB, and one from extract through infoboxes and load.

## Architecture Decisions

### Why a Two-Pass Pipeline?

Resolving a link needs the id of its target, which may appear later in the dump.
Building the index first (fast, no text) lets the extraction pass resolve every link and redirect.

### Why Chunked Extraction?

Parallel processing finishes pages out of order, so "the last page done" is not a safe resume point.
Chunks give a barrier: after each one, everything before it is fully on disk, and the checkpoint records exactly how long each CSV was at that moment.

### Why FxHashMap?

FxHash is faster than SipHash, and the input is a trusted dump, so hash-flooding resistance buys nothing.

### Why One Writer in Dump Order?

Locked, sharded writers wrote rows in whatever order threads won the locks, so two runs gave different files and a resume could only be compared after sorting.
One writer appending each chunk in dump order makes the output byte-identical across runs and across a crash and resume.
It also removes the merge pass, since analytics and load read the files extract writes.
Writing overlaps processing, so the writer costs one core rather than a pause.

### Why DuckDB?

It is an embedded, multithreaded analytical database: a single file, no server, hostable on a laptop or a small cloud machine.
It bulk-loads the CSVs directly with `read_csv`.
The CSVs stay the source of truth, so another store could load them later.

### Why CSR for Analytics?

Compressed sparse rows store a graph in about 8 bytes per link plus a pointer per node, far less than per-node adjacency lists, and they are cache-friendly for PageRank.

### Why Label Propagation Instead of Louvain?

It is simpler, fast, and gives reasonable communities on the Wikipedia graph; full Louvain modularity optimization may come later.

### Why Multistream Parallel Parsing?

A standard dump is one bz2 stream, so decompression is sequential even with `lbzip2`.
A multistream dump is hundreds of thousands of independent streams; with their offsets from the index file, each worker can seek, decompress and parse on its own.

## Troubleshooting

- **Build cannot find `libduckdb`**: `brew install duckdb`, or set `DUCKDB_LIB_DIR` and `DUCKDB_INCLUDE_DIR` to an unpacked prebuilt DuckDB release, as CI does.
- **"Multistream index does not match dump"**: the dump is incomplete (often still downloading) or does not belong to that index.
- **Slow extraction**: release build and a multistream dump; install `lbzip2` for standard dumps.
- **Index cache invalid**: `--no-cache` rebuilds it; it is also rebuilt automatically when the dump or `CACHE_VERSION` changes.
- **Checkpoint conflicts**: `--clean` to start over, `--resume` to continue; a checkpoint from a different dump, output directory or reading mode is ignored, as is one from before `CHECKPOINT_VERSION` 8.
- **Analytics or load finds no `nodes.csv`**: run `dedalus extract -o <dir>` first.
- **Load refuses an existing database**: pass `--clean`.
