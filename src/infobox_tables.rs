//! Flattens the infoboxes in `content.jsonl` into `infobox_fields.csv` and
//! `infobox_field_targets.csv`.

use crate::atomic_file::write_atomically;
use crate::cache;
use crate::config::{BUFREADER_CAPACITY, INFOBOX_BATCH_LINES};
use crate::content;
use crate::csv_util::CsvType;
use crate::index::WikiIndex;
use crate::infobox::{Infobox, normalize_infobox_type, normalize_key};
use crate::models::CONTENT_FILE;
use anyhow::{Context, Result};
use memchr::memmem;
use rayon::prelude::*;
use rustc_hash::FxHashSet;
use serde::{Deserialize, Serialize};
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::Path;
use std::time::Instant;
use tracing::info;

pub const INFOBOX_FIELDS_FILE: &str = "infobox_fields.csv";
pub const INFOBOX_FIELDS_HEADER: [&str; 8] = [
    "article_id:int",
    "box_idx:int",
    "field_idx:int",
    "infobox_type",
    "infobox_type_raw",
    "key",
    "key_raw",
    "value",
];

pub const INFOBOX_TARGETS_FILE: &str = "infobox_field_targets.csv";
pub const INFOBOX_TARGETS_HEADER: [&str; 7] = [
    "article_id:int",
    "box_idx:int",
    "field_idx:int",
    "key",
    "ord:int",
    "target_title",
    "dst:int",
];

/// `ArticleBlob` leaves `infoboxes` out when it is empty. Inside a JSON string
/// every quote is escaped, so this exact byte run can only be the key.
const INFOBOXES_KEY: &[u8] = b"\"infoboxes\":";

pub struct InfoboxConfig {
    /// The dump `index.cache` was built from; the cache is checked against it.
    pub input: String,
    pub output_dir: String,
}

#[derive(Debug)]
pub struct InfoboxStats {
    pub field_rows: u64,
    pub target_rows: u64,
    pub elapsed_secs: f64,
}

/// The two fields of a `content.jsonl` line this pass reads.
#[derive(Deserialize)]
struct ArticleInfoboxes {
    id: u32,
    #[serde(default)]
    infoboxes: Vec<Infobox>,
}

#[derive(Serialize, Debug, PartialEq)]
struct FieldRow {
    article_id: u32,
    box_idx: u16,
    field_idx: u16,
    infobox_type: String,
    infobox_type_raw: String,
    key: String,
    key_raw: String,
    value: String,
}

#[derive(Serialize, Debug, PartialEq)]
struct TargetRow {
    article_id: u32,
    box_idx: u16,
    field_idx: u16,
    key: String,
    ord: u16,
    target_title: String,
    dst: Option<u32>,
}

/// `dst` is NULL unless the target is a row of `nodes.csv`: under `--limit` the
/// index resolves titles that never became articles.
struct Resolver<'a> {
    index: &'a WikiIndex,
    articles: &'a FxHashSet<u32>,
}

impl Resolver<'_> {
    fn dst(&self, canonical_title: &str) -> Option<u32> {
        self.index
            .resolve_canonical(canonical_title)
            .filter(|id| self.articles.contains(id))
    }
}

fn small_index(i: usize, what: &str, article_id: u32) -> Result<u16> {
    u16::try_from(i)
        .with_context(|| format!("Article {article_id} has more {what} than a USMALLINT counts"))
}

fn field_rows(article: &ArticleInfoboxes) -> Result<Vec<FieldRow>> {
    let mut rows = Vec::new();
    for (idx, infobox) in article.infoboxes.iter().enumerate() {
        let box_idx = small_index(idx, "infoboxes", article.id)?;
        let infobox_type = normalize_infobox_type(&infobox.infobox_type);
        for (field, (key_raw, value)) in infobox.fields.iter().enumerate() {
            rows.push(FieldRow {
                article_id: article.id,
                box_idx,
                field_idx: small_index(field, "fields in one infobox", article.id)?,
                infobox_type: infobox_type.clone(),
                infobox_type_raw: infobox.infobox_type.clone(),
                key: normalize_key(key_raw),
                key_raw: key_raw.clone(),
                value: value.clone(),
            });
        }
    }
    Ok(rows)
}

fn target_rows(article: &ArticleInfoboxes, resolver: &Resolver) -> Result<Vec<TargetRow>> {
    let mut rows = Vec::new();
    for (idx, infobox) in article.infoboxes.iter().enumerate() {
        let box_idx = small_index(idx, "infoboxes", article.id)?;
        for (field, (key_raw, value)) in infobox.fields.iter().enumerate() {
            let field_idx = small_index(field, "fields in one infobox", article.id)?;
            let key = normalize_key(key_raw);
            for (ord, (_, title)) in content::article_links(value).enumerate() {
                let dst = resolver.dst(&title);
                rows.push(TargetRow {
                    article_id: article.id,
                    box_idx,
                    field_idx,
                    key: key.clone(),
                    ord: small_index(ord, "links in one field", article.id)?,
                    target_title: title.into_owned(),
                    dst,
                });
            }
        }
    }
    Ok(rows)
}

/// Lines without infoboxes are skipped on a substring search, without parsing.
fn line_rows<R, F>(line: &str, line_no: u64, rows_of: &F) -> Result<Vec<R>>
where
    F: Fn(&ArticleInfoboxes) -> Result<Vec<R>>,
{
    if memmem::find(line.as_bytes(), INFOBOXES_KEY).is_none() {
        return Ok(Vec::new());
    }
    let article: ArticleInfoboxes = serde_json::from_str(line)
        .with_context(|| format!("{CONTENT_FILE} line {line_no} is not an article"))?;
    rows_of(&article)
}

/// Rows come out in line order at any thread count, since rayon's `collect`
/// keeps batch order. Returns the number of rows written.
fn write_rows<R, F>(output_dir: &str, file_name: &str, header: &[&str], rows_of: F) -> Result<u64>
where
    R: Serialize + Send,
    F: Fn(&ArticleInfoboxes) -> Result<Vec<R>> + Sync,
{
    let content_path = Path::new(output_dir).join(CONTENT_FILE);
    let content = File::open(&content_path).with_context(|| {
        format!(
            "Failed to open {}; run 'dedalus extract' first",
            content_path.display()
        )
    })?;
    let mut lines = BufReader::with_capacity(BUFREADER_CAPACITY, content).lines();
    let path = Path::new(output_dir).join(file_name);
    let mut rows_written = 0u64;
    write_atomically(&path, |out| {
        let mut writer = csv::WriterBuilder::new()
            .has_headers(false)
            .from_writer(out);
        writer.write_record(header)?;
        let mut first_line_no = 1u64;
        loop {
            let batch: Vec<String> = lines
                .by_ref()
                .take(INFOBOX_BATCH_LINES)
                .collect::<std::io::Result<_>>()
                .with_context(|| format!("Failed to read {}", content_path.display()))?;
            if batch.is_empty() {
                break;
            }
            let rows: Vec<Vec<R>> = batch
                .par_iter()
                .enumerate()
                .map(|(i, line)| line_rows(line, first_line_no + i as u64, &rows_of))
                .collect::<Result<_>>()?;
            for row in rows.iter().flatten() {
                writer.serialize(row)?;
                rows_written += 1;
            }
            first_line_no += batch.len() as u64;
        }
        writer.flush()?;
        Ok(())
    })
    .with_context(|| format!("Failed to write {}", path.display()))?;
    Ok(rows_written)
}

/// A stale cache means `content.jsonl` came from another dump, so this refuses
/// rather than rebuilding an index that would not match.
fn load_index(config: &InfoboxConfig) -> Result<WikiIndex> {
    let cache_path = cache::cache_path(&config.output_dir);
    match cache::try_load_index(&cache_path, &config.input)? {
        cache::CacheLoad::Loaded(index) => Ok(index),
        outcome => anyhow::bail!(
            "{} is missing or was not built from {} ({}); run 'dedalus extract -i {} -o {}' first",
            cache_path.display(),
            config.input,
            outcome.reason(),
            config.input,
            config.output_dir
        ),
    }
}

fn read_article_ids(output_dir: &str) -> Result<FxHashSet<u32>> {
    let path = Path::new(output_dir).join(CsvType::Nodes.file_name());
    let mut reader = csv::Reader::from_path(&path).with_context(|| {
        format!(
            "Failed to open {}; run 'dedalus extract' first",
            path.display()
        )
    })?;
    let mut ids = FxHashSet::default();
    for record in reader.byte_records() {
        let record = record.with_context(|| format!("Failed to read {}", path.display()))?;
        let id = record
            .get(0)
            .and_then(|field| std::str::from_utf8(field).ok())
            .and_then(|field| field.parse().ok())
            .with_context(|| format!("{} has a row without a numeric id", path.display()))?;
        ids.insert(id);
    }
    Ok(ids)
}

/// Each CSV is its own atomic write over its own read of `content.jsonl`.
pub fn run_infoboxes(config: &InfoboxConfig) -> Result<InfoboxStats> {
    let start = Instant::now();
    let output_dir = &config.output_dir;
    let index = load_index(config)?;
    let articles = read_article_ids(output_dir)?;

    let fields = write_rows(
        output_dir,
        INFOBOX_FIELDS_FILE,
        &INFOBOX_FIELDS_HEADER,
        field_rows,
    )?;
    info!(rows = fields, "Infobox fields written");

    let resolver = Resolver {
        index: &index,
        articles: &articles,
    };
    let targets = write_rows(
        output_dir,
        INFOBOX_TARGETS_FILE,
        &INFOBOX_TARGETS_HEADER,
        |article| target_rows(article, &resolver),
    )?;
    info!(rows = targets, "Infobox link targets written");

    Ok(InfoboxStats {
        field_rows: fields,
        target_rows: targets,
        elapsed_secs: start.elapsed().as_secs_f64(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::ArticleBlob;
    use tempfile::TempDir;

    fn blob(id: u32, infoboxes: Vec<Infobox>) -> ArticleBlob {
        ArticleBlob {
            id,
            title: format!("Article {id}"),
            abstract_text: String::new(),
            categories: Vec::new(),
            infoboxes,
            sections: Vec::new(),
            timestamp: None,
            is_disambiguation: false,
        }
    }

    fn infobox(infobox_type: &str, fields: &[(&str, &str)]) -> Infobox {
        Infobox {
            infobox_type: infobox_type.to_string(),
            fields: fields
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
        }
    }

    const INFLUENCED_BY: &str = "{{plainlist|\n* [[C++]]\n* [[Haskell (programming language)|Haskell]]\n\
                                 * [[OCaml#History|OCaml]]\n* [[ML language]]\n\
                                 * [[File:Ferris.svg|20px]]\n}}";

    /// The running example's two infoboxes, as the parser leaves them.
    fn rust_infoboxes() -> Vec<Infobox> {
        vec![
            infobox(
                "Infobox programming language",
                &[
                    ("name", "Rust"),
                    ("influenced_by", INFLUENCED_BY),
                    ("Designed by", "[[Graydon Hoare|Graydon {{nowrap|Hoare}}]]"),
                ],
            ),
            infobox("Infobox_software", &[("developer", "[[Mozilla]]")]),
        ]
    }

    fn write_content(dir: &Path, blobs: &[ArticleBlob]) {
        let lines: String = blobs
            .iter()
            .map(|b| serde_json::to_string(b).unwrap() + "\n")
            .collect();
        std::fs::write(dir.join(CONTENT_FILE), lines).unwrap();
    }

    fn example_index() -> WikiIndex {
        let title_to_id = [
            ("C++", 10),
            ("Haskell (programming language)", 11),
            ("OCaml", 12),
            ("ML (programming language)", 13),
            ("Mozilla", 14),
        ]
        .iter()
        .map(|(title, id)| (title.to_string(), *id))
        .collect();
        let redirects = [(
            "ML language".to_string(),
            "ML (programming language)".to_string(),
        )]
        .into_iter()
        .collect();
        WikiIndex::new(title_to_id, redirects)
    }

    #[test]
    fn every_field_of_every_infobox_is_a_row() {
        let article = ArticleInfoboxes {
            id: 1,
            infoboxes: rust_infoboxes(),
        };
        let rows = field_rows(&article).unwrap();
        let summary: Vec<(u16, u16, &str, &str)> = rows
            .iter()
            .map(|r| {
                (
                    r.box_idx,
                    r.field_idx,
                    r.infobox_type.as_str(),
                    r.key.as_str(),
                )
            })
            .collect();
        assert_eq!(
            summary,
            [
                (0, 0, "programming language", "name"),
                (0, 1, "programming language", "influenced_by"),
                (0, 2, "programming language", "designed_by"),
                (1, 0, "software", "developer"),
            ]
        );
        assert_eq!(rows[1].value, INFLUENCED_BY, "values stay raw");
        assert_eq!(rows[2].key_raw, "Designed by");
        assert_eq!(rows[3].infobox_type_raw, "Infobox_software");
    }

    #[test]
    fn articles_without_infoboxes_write_no_rows() {
        let dir = TempDir::new().unwrap();
        write_content(dir.path(), &[blob(2, Vec::new()), blob(5, Vec::new())]);
        let output = dir.path().to_str().unwrap();
        let rows = write_rows(
            output,
            INFOBOX_FIELDS_FILE,
            &INFOBOX_FIELDS_HEADER,
            field_rows,
        )
        .unwrap();
        assert_eq!(rows, 0);
        assert_eq!(
            std::fs::read_to_string(dir.path().join(INFOBOX_FIELDS_FILE)).unwrap(),
            "article_id:int,box_idx:int,field_idx:int,infobox_type,infobox_type_raw,key,key_raw,value\n"
        );
    }

    #[test]
    fn a_repeated_key_gets_its_own_field_idx() {
        let article = ArticleInfoboxes {
            id: 1,
            infoboxes: vec![infobox(
                "Infobox album",
                &[
                    ("genre", "[[Rock music|Rock]]"),
                    ("genre", "[[Pop music|Pop]]"),
                ],
            )],
        };
        let keys: Vec<(u16, String)> = field_rows(&article)
            .unwrap()
            .into_iter()
            .map(|r| (r.field_idx, r.key))
            .collect();
        assert_eq!(keys, [(0, "genre".to_string()), (1, "genre".to_string())]);
    }

    /// Enough articles for several batches.
    fn fields_csv_with_threads(threads: usize) -> Vec<u8> {
        let dir = TempDir::new().unwrap();
        let blobs: Vec<ArticleBlob> = (0..(INFOBOX_BATCH_LINES * 3 / 2) as u32)
            .map(|i| {
                let value = format!("[[Title {i}]]");
                blob(i, vec![infobox("Infobox thing", &[("k", value.as_str())])])
            })
            .collect();
        write_content(dir.path(), &blobs);
        let output = dir.path().to_str().unwrap();
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(threads)
            .build()
            .unwrap();
        pool.install(|| {
            write_rows(
                output,
                INFOBOX_FIELDS_FILE,
                &INFOBOX_FIELDS_HEADER,
                field_rows,
            )
        })
        .unwrap();
        std::fs::read(dir.path().join(INFOBOX_FIELDS_FILE)).unwrap()
    }

    #[test]
    fn fields_csv_is_the_same_at_any_thread_count() {
        assert_eq!(fields_csv_with_threads(1), fields_csv_with_threads(8));
    }

    #[test]
    fn a_corrupt_line_is_an_error_with_its_line_number() {
        let dir = TempDir::new().unwrap();
        std::fs::write(
            dir.path().join(CONTENT_FILE),
            "{\"id\":1,\"title\":\"A\",\"abstract_text\":\"\"}\n{\"id\":2,\"infoboxes\":[oops\n",
        )
        .unwrap();
        let output = dir.path().to_str().unwrap();
        let err = write_rows(
            output,
            INFOBOX_FIELDS_FILE,
            &INFOBOX_FIELDS_HEADER,
            field_rows,
        )
        .unwrap_err();
        assert!(format!("{err:#}").contains("line 2"), "{err:#}");
        assert!(!dir.path().join(INFOBOX_FIELDS_FILE).exists());
    }

    #[test]
    fn link_targets_resolve_through_redirects_and_keep_red_links() {
        let index = example_index();
        let articles: FxHashSet<u32> = [10, 11, 12, 13].into_iter().collect();
        let resolver = Resolver {
            index: &index,
            articles: &articles,
        };
        let article = ArticleInfoboxes {
            id: 1,
            infoboxes: rust_infoboxes(),
        };
        let rows = target_rows(&article, &resolver).unwrap();
        let summary: Vec<String> = rows
            .iter()
            .map(|r| {
                format!(
                    "{} {} {} {} {} {:?}",
                    r.box_idx, r.field_idx, r.key, r.ord, r.target_title, r.dst
                )
            })
            .collect();
        assert_eq!(
            summary,
            [
                "0 1 influenced_by 0 C++ Some(10)",
                "0 1 influenced_by 1 Haskell (programming language) Some(11)",
                "0 1 influenced_by 2 OCaml Some(12)",
                "0 1 influenced_by 3 ML language Some(13)",
                "0 2 designed_by 0 Graydon Hoare None",
                "1 0 developer 0 Mozilla None",
            ]
        );
    }

    #[test]
    fn a_missing_index_cache_is_refused_before_anything_is_written() {
        let dir = TempDir::new().unwrap();
        write_content(dir.path(), &[blob(1, rust_infoboxes())]);
        let config = InfoboxConfig {
            input: "dump.xml.bz2".to_string(),
            output_dir: dir.path().to_str().unwrap().to_string(),
        };
        let err = run_infoboxes(&config).unwrap_err();
        assert!(format!("{err:#}").contains("index.cache"), "{err:#}");
        assert!(!dir.path().join(INFOBOX_FIELDS_FILE).exists());
    }
}
