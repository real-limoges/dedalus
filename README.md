# Dedalus

A Rust pipeline that turns a Wikipedia XML dump into graph data.
Dedalus extracts articles, links, categories, images and external links from a compressed dump.
It computes PageRank, communities and degree over the link graph, and loads everything into a single [DuckDB](https://duckdb.org) file.

Every stage also leaves plain CSV files behind, so the output is usable without DuckDB.

## What It Does

```
Wikipedia dump (.xml.bz2)
    |
    v
[Extract]   ---> CSV files + content.jsonl
    |
    v
[Analytics] ---> analytics.csv (PageRank, communities, degree)
    |
    v
[Infoboxes] ---> infobox_fields.csv + infobox_field_targets.csv
    |
    v
[Load]      ---> wikipedia.duckdb
```

## Quick Start

```bash
brew install duckdb            # the build links Homebrew's libduckdb
cargo build --release

# Run the full pipeline (extract -> analytics -> infoboxes -> load)
dedalus pipeline -i enwiki-latest-pages-articles-multistream.xml.bz2 -o output/ -v

# Try a small slice first
dedalus pipeline -i enwiki-latest-pages-articles-multistream.xml.bz2 -o output/ --limit 10000 -v

# Query the result
duckdb output/wikipedia.duckdb
```

## Getting a Wikipedia Dump

`dedalus download` fetches the **multistream** dump and its index, and checks both against Wikimedia's SHA-1 list:

```bash
dedalus download -o ~/models                  # the release latest/ points at
dedalus download -o ~/models --date 20261101  # a specific release
```

It reads the release date from `latest/`, then downloads from that date's directory, so the files keep their dated names (`enwiki-20261101-pages-articles-multistream.xml.bz2`).
An interrupted download resumes from its `.part` file, and a mirror that fails or stalls for 60 seconds hands over to the next.
A file gets its final name only once its SHA-1 matches; a mismatched part is deleted so a rerun starts over.
`--mirror <url>` replaces the built-in mirror list.
The SHA-1 list always comes from dumps.wikimedia.org, never a mirror, so a mirror cannot serve an altered dump with a list to match.
If dumps.wikimedia.org cannot be reached, the download stops.

A multistream dump is a few hundred thousand independent bz2 streams of about 100 pages each, and the index file lists their byte offsets.
Dedalus uses the index to decompress and parse streams in parallel on every core.
The index is found automatically when it sits beside the dump with the matching name; otherwise pass `--multistream-index`.
A standard (single-stream) dump works too, but decompression is then sequential.

Dedalus checks that every offset in the index lies inside the dump.
A dump that is still downloading fails that check and is refused, instead of being read partway.

## Prerequisites

- **Rust 1.94+**: [install via rustup](https://rustup.rs/).
- **DuckDB 2.0** from Homebrew: `brew install duckdb`.
  `.cargo/config.toml` points the build at `/opt/homebrew/opt/duckdb`.
  On a machine without Homebrew, download the prebuilt library from DuckDB's GitHub release (for example `duckdb-shared-libs-linux-amd64.tar.gz`).
  Then set `DUCKDB_LIB_DIR` and `DUCKDB_INCLUDE_DIR` to where it was unpacked, as CI does, and on Linux set `LD_LIBRARY_PATH` too.
  The `duckdb` crate version must match the library: crate `1.20000.x` wraps DuckDB 2.0.x.
- **lbzip2** (optional): parallel decompression for standard, non-multistream dumps (`brew install lbzip2`).

## Subcommands

### `pipeline`: Full Workflow (Recommended)

Runs extract, analytics, infoboxes, and load in sequence.

```bash
dedalus pipeline -i <dump.xml.bz2> -o <output-dir> [OPTIONS]
```

| Flag | Description | Default |
|------|-------------|---------|
| `-i, --input` | Path to the Wikipedia dump (`.xml.bz2`) | Required |
| `-o, --output` | Output directory | Required |
| `--limit <N>` | Stop after this many pages (for testing) | None |
| `--checkpoint-interval <N>` | Pages per extraction chunk; a checkpoint is saved after each | `10000` |
| `--resume` | Resume extraction from the last checkpoint | Off |
| `--no-cache` | Rebuild the title index instead of loading `index.cache` | Off |
| `--clean` | Clear existing checkpoint and outputs before starting | Off |
| `--no-analytics` | Skip analytics | Off |
| `--no-infoboxes` | Skip the infobox pass | Off |
| `--no-load` | Skip the DuckDB load | Off |
| `--db-path` | DuckDB file, relative to the output directory | `wikipedia.duckdb` |
| `--multistream-index` | Path to the multistream index file | Auto-detected |

The pipeline always replaces the DuckDB file, since it has just rewritten the CSVs the file mirrors.

### `download`: Fetch a Dump

Fetches one dated multistream dump and its index from Wikimedia, checking both against its SHA-1 list.

```bash
dedalus download -o <output-dir> [OPTIONS]
```

| Flag | Description | Default |
|------|-------------|---------|
| `-o, --output` | Directory to download the dump and index into | Required |
| `--date <YYYYMMDD>` | Dump date | The release `latest/` points at |
| `--mirror <url>` | Mirror base URL, ending in `/`, to use instead of the built-in list | Wikimedia |

An interrupted download resumes from its `.part` file and is renamed only once its SHA-1 matches the list.

### `extract`: CSV and JSON Extraction

```bash
dedalus extract -i <dump.xml.bz2> -o <output-dir> [OPTIONS]
```

Takes the same extraction flags as `pipeline` (`--limit`, `--checkpoint-interval`, `--resume`, `--no-cache`, `--clean`, `--multistream-index`), plus `--dry-run`, which writes no output files; `--clean` still removes the output directory.

Extraction writes one file per CSV type (`nodes.csv`, `edges.csv`, ...), with rows in dump order, so two runs over the same dump write the same bytes.
It reads the dump in chunks of `--checkpoint-interval` pages.
After each chunk every file is flushed and a checkpoint is saved, recording where reading stopped and how long each CSV was.
`--resume` cuts each CSV back to that length and continues from the next chunk.
An interrupted run then ends with exactly the output of an uninterrupted one.

### `analytics`: Graph Analytics

Computes PageRank, communities (label propagation) and in plus out degree over the LINKS_TO edges, and writes them to `analytics.csv`.
SEE_ALSO edges, and edges to pages that are not in `nodes.csv`, are left out.

```bash
dedalus analytics -o <output-dir> [OPTIONS]
```

| Flag | Description | Default |
|------|-------------|---------|
| `-o, --output` | Directory holding the extracted CSVs | Required |
| `--pagerank-iterations` | Maximum PageRank iterations | `20` |
| `--damping` | PageRank damping factor | `0.85` |

### `infoboxes`: Infobox Tables

Flattens the infoboxes in `content.jsonl` into two CSVs.
`infobox_fields.csv` has one row per field of each infobox.
`infobox_field_targets.csv` has one row per article link inside a field value, resolved through redirects.

```bash
dedalus infoboxes -i <dump.xml.bz2> -o <output-dir>
```

| Flag | Description | Default |
|------|-------------|---------|
| `-i, --input` | The dump `index.cache` was built from, spelled as it was given to `extract` | Required |
| `-o, --output` | Directory holding `content.jsonl`, `nodes.csv` and `index.cache` | Required |

The pass refuses to run when `index.cache` is missing or was built from another dump.
Every extraction deletes both CSVs, since they are derived from `content.jsonl`.

### `load`: DuckDB Load

Copies the extracted CSVs and `content.jsonl` into one DuckDB file, with `analytics.csv` and the two infobox CSVs when they exist.

```bash
dedalus load -o <output-dir> [OPTIONS]
```

| Flag | Description | Default |
|------|-------------|---------|
| `-o, --output` | Directory holding the extracted CSVs | Required |
| `--db-path` | DuckDB file, relative to the output directory | `wikipedia.duckdb` |
| `--clean` | Replace the database if it already exists | Off |

The database is built in a `.tmp` file and renamed into place once every table has loaded.
A failed load keeps the previous database.

### `stats`: Output Statistics

Shows CSV file sizes, the size of `content.jsonl`, the DuckDB file size and total disk usage.

```bash
dedalus stats -o <output-dir>
```

### `tui`: Interactive Terminal UI

A form for each operation (Extract, Analytics, Infoboxes, Load), with live extraction stats and a scrolling log.

```bash
dedalus tui
```

| Key | Screen | Action |
|-----|--------|--------|
| `Tab`, `Shift+Tab` | Config | Switch operation |
| `Up`, `Down` | Config | Move between fields |
| `Enter` | Config | Toggle a checkbox, or start the operation |
| `Space` | Config | Toggle a checkbox |
| `Esc` | Config | Quit |
| `q` | Config | Quit, unless a text field is selected |
| `c`, `Esc` | Progress | Cancel an extraction after the current chunk (resume later with Resume) |
| `Up`, `Down`, `End` | Progress | Scroll the log; `End` follows new lines again |
| `r` | Done | Back to the config screen |
| `q`, `Esc` | Done | Quit |
| `Ctrl+C` | Any | Quit |

### Global Flags

| Flag | Description |
|------|-------------|
| `-v` | INFO logging |
| `-vv` | DEBUG logging |
| `-vvv` | TRACE logging |

## Example Workflows

```bash
# Full pipeline
dedalus pipeline -i enwiki-multistream.xml.bz2 -o output/ -v

# CSVs only, no DuckDB
dedalus pipeline -i enwiki-multistream.xml.bz2 -o output/ --no-load -v

# Step by step
dedalus extract -i enwiki-multistream.xml.bz2 -o output/ -v
dedalus analytics -o output/
dedalus infoboxes -i enwiki-multistream.xml.bz2 -o output/
dedalus load -o output/ --clean

# Resume an interrupted extraction
dedalus extract -i enwiki-multistream.xml.bz2 -o output/ --resume -v
```

## Output Format

```
output/
├── nodes.csv                   # Articles: id, title
├── edges.csv                   # Article links: source, target, LINKS_TO or SEE_ALSO
├── categories.csv              # Category nodes (deduplicated)
├── article_categories.csv      # Article-to-category rows
├── image_nodes.csv             # Image nodes (deduplicated)
├── article_images.csv          # Article-to-image rows
├── external_link_nodes.csv     # External link nodes (deduplicated)
├── article_external_links.csv  # Article-to-external-link rows
├── content.jsonl               # Article content, one JSON object per line
├── analytics.csv               # id, pagerank, community, degree
├── infobox_fields.csv          # One row per infobox field
├── infobox_field_targets.csv   # One row per article link in an infobox field
├── wikipedia.duckdb            # All of the above as DuckDB tables
├── index.cache                 # Cached title-to-id index
└── checkpoint.bin              # Resume state, removed when extraction completes
```

The CSV headers use a typed-column style (`id:ID`, `:START_ID`, `:TYPE`).
Titles are stored in MediaWiki's canonical form (first letter uppercase, underscores as spaces).
A link target or category name written either way resolves to the same entry.

### DuckDB Tables

| Table | Columns |
|-------|---------|
| `articles` | `id`, `title` |
| `links` | `src`, `dst`, `type` (`LINKS_TO` or `SEE_ALSO`) |
| `categories`, `article_categories` | `id`, `name`; `article_id`, `category_id` |
| `images`, `article_images` | `id`, `filename`; `article_id`, `image_id` |
| `external_links`, `article_external_links` | `id`, `url`; `article_id`, `link_id` |
| `article_content` | `id`, `title`, `abstract_text`, `categories`, `infoboxes`, `sections`, `timestamp`, `is_disambiguation` |
| `analytics` | `id`, `pagerank`, `community`, `degree` |
| `infobox_fields` | `article_id`, `box_idx`, `field_idx`, `infobox_type`, `infobox_type_raw`, `key`, `key_raw`, `value` |
| `infobox_field_targets` | `article_id`, `box_idx`, `field_idx`, `key`, `ord`, `target_title`, `dst` (NULL when the target is not an article) |
| `article_meta` (view) | `article_id`, `timestamp`, `is_disambiguation` |

`infobox_type` and `key` are normalized: `Infobox programming language` becomes `programming language`, and `influenced by` becomes `influenced_by`.
A target joins to its field on `(article_id, box_idx, field_idx)`.

```sql
-- The ten highest-ranked articles
SELECT a.title, x.pagerank
FROM analytics x JOIN articles a USING (id)
ORDER BY x.pagerank DESC LIMIT 10;

-- What an article links to
SELECT t.title
FROM links l JOIN articles t ON t.id = l.dst
WHERE l.src = (SELECT id FROM articles WHERE title = 'Rust (programming language)')
  AND l.type = 'LINKS_TO';

-- The largest communities, named by one member
SELECT a.title, count(*) AS size
FROM analytics x JOIN articles a ON a.id = x.community
GROUP BY a.title ORDER BY size DESC LIMIT 10;

-- What influenced a language, from its infobox
SELECT t.target_title, t.dst
FROM infobox_field_targets t JOIN articles a ON a.id = t.article_id
WHERE a.title = 'Rust (programming language)' AND t.key = 'influenced_by'
ORDER BY t.ord;
```

A community is identified by the page id of one of its articles.

### Article Content

Each article is one line of `content.jsonl`, in dump order (shown here spread over several lines):

```json
{
  "id": 12345,
  "title": "Example Article",
  "abstract_text": "The lead section as plain text, links shown as their visible text...",
  "categories": ["Category A", "Category B"],
  "infoboxes": [{"infobox_type": "Infobox software", "fields": [["name", "Example"]]}],
  "sections": ["History", "Design", "See also"],
  "timestamp": "2024-01-15T10:30:00Z",
  "is_disambiguation": false
}
```

Empty lists and a false `is_disambiguation` are left out of the file.
In `article_content` they come back as empty lists and `false`.
`SELECT * FROM article_content WHERE id = 12345` finds one article.

## Resources

Timings and peak memory on the full English dump have not been measured since the pipeline was reworked.
The analytics graph is estimated at about 8 bytes per link, around 2 GB for 200 million links.
Extraction holds the title index and the category, image and external link names seen so far.
By estimate, together these can run to several GB.
Plan for 16 GB of RAM or more and an SSD.

## Architecture

1. **Index**: streams the dump without article text, building a title-to-id map (`FxHashMap`) and a redirect table; redirect chains are followed up to 5 hops.
   With a multistream dump, streams are parsed in parallel.
2. **Extract**: reads the dump again in ordered chunks, processing each chunk's pages in parallel with rayon.
   One writer appends every row in dump order and deduplicates category, image and external link names with `FxHashSet`s.
   Chunk N is written while chunk N+1 is processed and chunk N+2 is read.
3. **Analytics**: builds a compressed sparse row graph from LINKS_TO edges in two passes over `edges.csv`.
   It then computes PageRank and label propagation, both in parallel with rayon, and degree.
   PageRank spreads the rank of pages with no outgoing links evenly, so ranks sum to 1.
4. **Infoboxes**: reads `content.jsonl` in batches, turns each batch's infoboxes into rows in parallel, and writes them in line order, once per CSV.
   Link targets resolve through the same title index and redirects as `LINKS_TO` edges.
5. **Load**: one `CREATE TABLE ... AS SELECT ... FROM read_csv(...)` per CSV, with explicit column types, and `read_json` for `content.jsonl`.

## Development

```bash
cargo build --release                  # Optimized binary
just lint                              # fmt --check, clippy -D warnings, cargo machete
just test                              # nextest, then doc tests
just deny                              # Advisories, licenses, bans, sources (deny.toml)
just msrv                              # Builds on rust-version from Cargo.toml
just smoke                             # Release binary through the whole pipeline on tests/fixtures/smoke.xml
just pre-push                          # lint, deny, test
git config core.hooksPath .githooks    # Run `just pre-push` before every push
```

## Troubleshooting

| Problem | Solution |
|---------|----------|
| Build cannot find `libduckdb` | `brew install duckdb`, or point `DUCKDB_LIB_DIR` and `DUCKDB_INCLUDE_DIR` at DuckDB's prebuilt library |
| Slow extraction | Use `--release` and a multistream dump; install `lbzip2` for standard dumps |
| "Multistream index does not match dump" | The dump is incomplete (often still downloading) or belongs to a different index |
| Stale index cache | `--no-cache` to rebuild |
| Interrupted extraction | `--resume` to continue, or `--clean` to restart |
| Analytics or load says no `nodes.csv` was found | Run `dedalus extract -o <dir>` first |
| Load says the database already exists | Pass `--clean` to replace it |

## License

BSD 2-Clause License.
See [LICENSE](LICENSE).
