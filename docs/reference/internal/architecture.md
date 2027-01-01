# Dedalus Architecture

Dedalus reads a compressed Wikipedia XML dump.
It writes CSV files describing the link graph and `content.jsonl`, one JSON line per article.
It also writes `analytics.csv`, with PageRank, community and degree per article, two infobox CSVs, and a DuckDB database file holding all of it.
The CSVs are the hand-off between passes; the DuckDB file is a copy of them for querying.
`dedalus pipeline` runs every pass in this order; each pass is also its own subcommand.

1. **Index** reads the dump (`.xml.bz2`).
2. **Extract** reads the dump again and writes the CSVs and `content.jsonl`.
3. **Analytics** reads the CSVs and writes `analytics.csv`.
4. **Infoboxes** reads `content.jsonl` and writes `infobox_fields.csv` and `infobox_field_targets.csv`.
5. **Load** copies the CSVs and `content.jsonl` into DuckDB.

The first two passes read the dump; the last three work only from extraction's output and `index.cache`.

## The Passes

**Index** (`src/index.rs`) reads every page without its text and builds `WikiIndex`: a map from normalized title to page id, and a map from redirect title to page id.
Each redirect chain is followed once, up to `REDIRECT_MAX_DEPTH` hops, while the index is built; redirects that lead nowhere are dropped.
The index is cached as `index.cache` in the output directory, keyed on the dump's size and modification time and on `CACHE_VERSION`.

**Extract** (`src/extract.rs`) reads every article again, with text, and writes eight CSVs (`nodes.csv` through `article_external_links.csv`) and `content.jsonl`.
Wikitext is mined by `src/content.rs` (links, categories, images, external links, abstract, sections) and `src/infobox.rs` (every infobox).
Link targets are resolved through the index; a link inside the article's "See also" section becomes a SEE_ALSO edge and any other link a LINKS_TO edge.
A link that resolves to the article's own id is dropped.
The dump is read in ordered chunks of `--checkpoint-interval` pages.
Each chunk's pages are processed in parallel by `process_chunk`, which returns each article's rows and its blob serialized as JSON, in dump order.
One writer, `OutputFiles`, then appends the rows to the CSVs and the blobs to `content.jsonl`, so two runs over the same dump write the same bytes.
The writer also drops category, image and external link nodes it has already written, and it alone updates the counters.
Three stages run at once in nested `rayon::join`s: chunk N is written while chunk N+1 is processed and chunk N+2 is read.
After the writer finishes a chunk, it flushes every file and saves `checkpoint.bin`.
The checkpoint holds the run's identity (dump path, size and mtime, output directory, reading mode) and the byte length of every CSV and of `content.jsonl`.
It also records where reading stopped: pages read for a standard dump, streams read for a multistream one.
`--resume` truncates each file back to its recorded length and continues from the next chunk.
An interrupted run then ends with the same output as an uninterrupted one.
A checkpoint whose identity does not match the current run is ignored, and a completed run removes it.
A fresh run overwrites the eight CSVs and `content.jsonl`.
Any run that writes, fresh or resumed, removes `analytics.csv` and the two infobox CSVs, since they are derived from what it changes.
On resume, the writer rebuilds its set of written node names from the node CSVs.

**Analytics** (`src/analytics.rs`) builds a compressed sparse row graph from the LINKS_TO edges in `edges.csv` and computes PageRank, label propagation communities and in plus out degree.
SEE_ALSO edges are left out, as are edges whose endpoints are not in `nodes.csv`.
PageRank and label propagation both run in parallel with rayon.
Label propagation is synchronous: each pass computes every node's label from the previous pass's labels.
Each node also casts one vote for its own label, so two linked nodes cannot swap labels forever.
Ties go to the smallest label.
It stops when no label changes or after `LABEL_PROPAGATION_MAX_ITERATIONS` passes, and logs how many labels changed in each pass at INFO.
On the full English dump it does not reach zero changes within 50 passes; about 2% of nodes are still changing when it stops.
Results go to `analytics.csv`, one row per article.

**Infoboxes** (`src/infobox_tables.rs`) flattens the infoboxes in `content.jsonl` into rows.
`infobox_fields.csv` has one row per field, with its infobox's position (`box_idx`), its own position in the infobox (`field_idx`), a normalized type and key, and the raw value.
`infobox_field_targets.csv` has one row per article link in a field value, found by the same `content::article_links` filter as `LINKS_TO` edges.
Each target resolves through `index.cache` and its redirects; `dst` is empty unless the target is a row of `nodes.csv`.
The pass refuses a missing `index.cache`, or one built from another dump, so it takes the dump's path with `-i`.
It reads `content.jsonl` once per CSV, in batches turned into rows in parallel and written in line order, and each CSV is its own `write_atomically`.
A line that does not parse stops the pass with its line number.

**Load** (`src/load.rs`) copies each CSV into one table of `wikipedia.duckdb`, using DuckDB's `read_csv` with explicit column types.
The tables are `articles`, `links` (with its `type` column, LINKS_TO or SEE_ALSO), `categories`, `article_categories`, `images`, `article_images`, `external_links`, `article_external_links`, and `analytics` when `analytics.csv` exists.
`content.jsonl` becomes `article_content`, read with `read_json`; a list or flag a line leaves out comes back empty or false rather than NULL.
The infobox CSVs become `infobox_fields` and `infobox_field_targets` when both exist; one without the other means an interrupted infobox pass, and load refuses.
An `article_meta` view (`article_id`, `timestamp`, `is_disambiguation`) sits over `article_content`.
The database is built as a `.tmp` file and renamed into place, so a failed load keeps the previous database.
`load` refuses to replace an existing database without `--clean`; `pipeline` always replaces it, since it has just rewritten the CSVs.
Locally the build links Homebrew's `libduckdb`, as set in `.cargo/config.toml`.
In CI, the `.github/actions/duckdb` action downloads DuckDB's prebuilt library for the runner (macOS arm64 or Linux x86-64) and points the build at it with environment variables.

## Two Ways to Read the Dump

A standard dump is one bz2 stream, decompressed sequentially by `WikiReader` in `src/parser.rs` (through `lbzip2` or `pbzip2` when either is on `PATH`).
A multistream dump is many independent bz2 streams plus an index file of their byte offsets.
`src/multistream.rs` reads that index.
Each rayon worker then seeks to, decompresses and parses its own stream, so both passes run on every core.
The index file is found from the dump's name (`*-multistream.xml.bz2` beside `*-multistream-index.txt.bz2`) or given with `--multistream-index`.

## On-Disk Output

| Path | Contents |
|---|---|
| `nodes.csv` | One row per article: `id:ID`, `title`, `:LABEL` |
| `edges.csv` | `:START_ID`, `:END_ID`, `:TYPE` (LINKS_TO or SEE_ALSO) |
| `categories.csv`, `article_categories.csv` | Category nodes and HAS_CATEGORY rows |
| `image_nodes.csv`, `article_images.csv` | Image nodes and HAS_IMAGE rows |
| `external_link_nodes.csv`, `article_external_links.csv` | External link nodes and HAS_LINK rows |
| `analytics.csv` | `id:ID`, `pagerank:double`, `community:long`, `degree:int`; the community is named by the page id of one of its articles |
| `content.jsonl` | Article content, one JSON line per article in dump order: abstract, sections, infoboxes, categories |
| `infobox_fields.csv` | One row per infobox field: `article_id`, `box_idx`, `field_idx`, normalized and raw type and key, raw value |
| `infobox_field_targets.csv` | One row per article link in a field value: `article_id`, `box_idx`, `field_idx`, `key`, `ord`, `target_title`, `dst` |
| `wikipedia.duckdb` | The DuckDB database, one table per CSV plus `article_content` and the `article_meta` view |
| `index.cache` | The cached title index |
| `checkpoint.bin` | Resume state, removed when a run completes |

The CSV headers use neo4j-admin's typed-column style (`id:ID`, `:START_ID`).
Nothing imports them into Neo4j any longer; the style is kept because it is self-describing.
