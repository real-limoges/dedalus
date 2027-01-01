//! Load pass: one DuckDB table per CSV and one for `content.jsonl`, plus the
//! `article_meta` view, with explicit column types so
//! the typed headers (`id:ID`, `:START_ID`) are not parsed.
//!
//! Built in `<db>.tmp` and renamed, so a failed build keeps the old database.
//! The old one is removed just before the rename, so a failed rename loses it.

use crate::analytics::ANALYTICS_FILE;
use crate::csv_util::{self, CsvType};
use crate::infobox_tables::{INFOBOX_FIELDS_FILE, INFOBOX_TARGETS_FILE};
use crate::models::CONTENT_FILE;
use anyhow::{Context, Result, bail};
use duckdb::Connection;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Instant;
use tracing::info;

/// `article_content` already holds both columns, so `article_meta` is a view, not a copy.
const ARTICLE_META_VIEW: &str = "CREATE VIEW article_meta AS \
    SELECT id AS article_id, timestamp, is_disambiguation FROM article_content;";

/// Relative to the output directory.
pub const DEFAULT_DB_FILE: &str = "wikipedia.duckdb";

#[derive(Debug, Clone)]
pub struct LoadConfig {
    pub output_dir: String,
    /// Relative paths are taken from `output_dir`.
    pub db_path: String,
    /// Otherwise an existing database is refused.
    pub replace: bool,
}

impl LoadConfig {
    pub fn new(output_dir: &str) -> Self {
        Self {
            output_dir: output_dir.to_string(),
            db_path: DEFAULT_DB_FILE.to_string(),
            replace: false,
        }
    }

    pub fn resolved_db_path(&self) -> PathBuf {
        let path = Path::new(&self.db_path);
        if path.is_absolute() {
            path.to_path_buf()
        } else {
            Path::new(&self.output_dir).join(path)
        }
    }
}

#[derive(Debug)]
pub struct LoadStats {
    pub db_path: PathBuf,
    /// Table name and row count, in load order.
    pub tables: Vec<(&'static str, u64)>,
    pub elapsed_secs: f64,
}

#[derive(Clone, Copy)]
enum SourceFormat {
    Csv,
    JsonLines,
}

struct TableSpec {
    name: &'static str,
    file: String,
    format: SourceFormat,
    /// A DuckDB struct literal of column name to type.
    columns: &'static str,
    /// Drops the constant `:LABEL` and `:TYPE` columns; `links` keeps `:TYPE`, where it varies.
    select: &'static str,
}

fn table_spec(csv_type: CsvType) -> TableSpec {
    let (name, columns, select) = match csv_type {
        CsvType::Nodes => (
            "articles",
            "{'id': 'UINTEGER', 'title': 'VARCHAR', 'label': 'VARCHAR'}",
            "id, title",
        ),
        CsvType::Edges => (
            "links",
            "{'src': 'UINTEGER', 'dst': 'UINTEGER', 'type': 'VARCHAR'}",
            "src, dst, type",
        ),
        CsvType::Categories => (
            "categories",
            "{'id': 'VARCHAR', 'name': 'VARCHAR', 'label': 'VARCHAR'}",
            "id, name",
        ),
        CsvType::ArticleCategories => (
            "article_categories",
            "{'article_id': 'UINTEGER', 'category_id': 'VARCHAR', 'type': 'VARCHAR'}",
            "article_id, category_id",
        ),
        CsvType::ImageNodes => (
            "images",
            "{'id': 'VARCHAR', 'filename': 'VARCHAR', 'label': 'VARCHAR'}",
            "id, filename",
        ),
        CsvType::ArticleImages => (
            "article_images",
            "{'article_id': 'UINTEGER', 'image_id': 'VARCHAR', 'type': 'VARCHAR'}",
            "article_id, image_id",
        ),
        CsvType::ExternalLinkNodes => (
            "external_links",
            "{'id': 'VARCHAR', 'url': 'VARCHAR', 'label': 'VARCHAR'}",
            "id, url",
        ),
        CsvType::ArticleExternalLinks => (
            "article_external_links",
            "{'article_id': 'UINTEGER', 'link_id': 'VARCHAR', 'type': 'VARCHAR'}",
            "article_id, link_id",
        ),
    };
    TableSpec {
        name,
        file: csv_type.file_name(),
        format: SourceFormat::Csv,
        columns,
        select,
    }
}

fn analytics_spec() -> TableSpec {
    TableSpec {
        name: "analytics",
        file: ANALYTICS_FILE.to_string(),
        format: SourceFormat::Csv,
        columns: "{'id': 'UINTEGER', 'pagerank': 'DOUBLE', 'community': 'UINTEGER', \
                  'degree': 'UINTEGER'}",
        select: "id, pagerank, community, degree",
    }
}

fn content_spec() -> TableSpec {
    TableSpec {
        name: "article_content",
        file: CONTENT_FILE.to_string(),
        format: SourceFormat::JsonLines,
        columns: "{'id': 'UINTEGER', 'title': 'VARCHAR', 'abstract_text': 'VARCHAR', \
                  'categories': 'VARCHAR[]', 'infoboxes': 'JSON', 'sections': 'VARCHAR[]', \
                  'timestamp': 'VARCHAR', 'is_disambiguation': 'BOOLEAN'}",
        select: "id, title, abstract_text, \
                 coalesce(categories, []::VARCHAR[]) AS categories, \
                 coalesce(infoboxes, '[]'::JSON) AS infoboxes, \
                 coalesce(sections, []::VARCHAR[]) AS sections, \
                 timestamp, \
                 coalesce(is_disambiguation, false) AS is_disambiguation",
    }
}

/// An empty CSV field reads as NULL, so the text columns that can be empty go back to `''`.
fn infobox_specs() -> [TableSpec; 2] {
    [
        TableSpec {
            name: "infobox_fields",
            file: INFOBOX_FIELDS_FILE.to_string(),
            format: SourceFormat::Csv,
            columns: "{'article_id': 'UINTEGER', 'box_idx': 'USMALLINT', \
                      'field_idx': 'USMALLINT', \
                      'infobox_type': 'VARCHAR', 'infobox_type_raw': 'VARCHAR', \
                      'key': 'VARCHAR', 'key_raw': 'VARCHAR', 'value': 'VARCHAR'}",
            select: "article_id, box_idx, field_idx, coalesce(infobox_type, '') AS infobox_type, \
                     infobox_type_raw, coalesce(key, '') AS key, key_raw, \
                     coalesce(value, '') AS value",
        },
        TableSpec {
            name: "infobox_field_targets",
            file: INFOBOX_TARGETS_FILE.to_string(),
            format: SourceFormat::Csv,
            columns: "{'article_id': 'UINTEGER', 'box_idx': 'USMALLINT', \
                      'field_idx': 'USMALLINT', 'key': 'VARCHAR', \
                      'ord': 'USMALLINT', 'target_title': 'VARCHAR', 'dst': 'UINTEGER'}",
            select: "article_id, box_idx, field_idx, coalesce(key, '') AS key, ord, \
                     target_title, dst",
        },
    ]
}

fn source_sql(spec: &TableSpec, path: &Path) -> String {
    let path = sql_string(&path.to_string_lossy());
    match spec.format {
        SourceFormat::Csv => format!(
            "read_csv({path}, header = true, quote = '\"', escape = '\"', columns = {})",
            spec.columns
        ),
        SourceFormat::JsonLines => format!(
            "read_json({path}, format = 'newline_delimited', columns = {})",
            spec.columns
        ),
    }
}

/// `analytics.csv` is loaded when present.
pub fn run_load(config: &LoadConfig) -> Result<LoadStats> {
    let start = Instant::now();
    let output_dir = &config.output_dir;
    let db_path = config.resolved_db_path();

    // Check every input before touching any database file.
    csv_util::require_csvs(output_dir)?;
    let mut specs: Vec<TableSpec> = CsvType::ALL
        .iter()
        .map(|&t| table_spec(t))
        .chain([content_spec()])
        .collect();
    for spec in &specs {
        let path = Path::new(output_dir).join(&spec.file);
        if !path.is_file() {
            bail!("Missing {}; run 'dedalus extract' first", path.display());
        }
    }
    let fields = Path::new(output_dir).join(INFOBOX_FIELDS_FILE).is_file();
    let targets = Path::new(output_dir).join(INFOBOX_TARGETS_FILE).is_file();
    match (fields, targets) {
        (true, true) => specs.extend(infobox_specs()),
        (false, false) => info!("No infobox CSVs; loading without the infobox tables"),
        (true, false) | (false, true) => bail!(
            "Only one of {INFOBOX_FIELDS_FILE} and {INFOBOX_TARGETS_FILE} is in {output_dir}; \
             run 'dedalus infoboxes' again"
        ),
    }
    if Path::new(output_dir).join(ANALYTICS_FILE).is_file() {
        specs.push(analytics_spec());
    } else {
        info!("No {ANALYTICS_FILE}; loading without the analytics table");
    }
    if db_path.exists() && !config.replace {
        bail!(
            "{} already exists; pass --clean to replace it",
            db_path.display()
        );
    }

    let tmp_path = with_suffix(&db_path, ".tmp");
    remove_database_files(&tmp_path)?;
    let tables = build_database(&tmp_path, output_dir, &specs)
        .with_context(|| format!("Failed to build {}", tmp_path.display()))?;

    // A stale .wal beside the old database would be replayed into the new one.
    remove_wal(&db_path)?;
    fs::rename(&tmp_path, &db_path)
        .with_context(|| format!("Failed to move the database to {}", db_path.display()))?;

    info!(path = %db_path.display(), "DuckDB load complete");
    Ok(LoadStats {
        db_path,
        tables,
        elapsed_secs: start.elapsed().as_secs_f64(),
    })
}

fn build_database(
    path: &Path,
    output_dir: &str,
    specs: &[TableSpec],
) -> Result<Vec<(&'static str, u64)>> {
    let conn = Connection::open(path)?;
    // Row order means nothing here, and keeping it stops DuckDB reading CSVs in parallel.
    conn.execute_batch("SET preserve_insertion_order = false;")?;
    let mut tables = Vec::with_capacity(specs.len());
    for spec in specs {
        let csv_path = Path::new(output_dir).join(&spec.file);
        info!(table = spec.name, file = %csv_path.display(), "Loading table");
        conn.execute_batch(&format!(
            "CREATE TABLE {name} AS SELECT {select} FROM {source};",
            name = spec.name,
            select = spec.select,
            source = source_sql(spec, &csv_path),
        ))
        .with_context(|| format!("Failed to load {}", csv_path.display()))?;
        let rows: i64 =
            conn.query_row(&format!("SELECT count(*) FROM {}", spec.name), [], |row| {
                row.get(0)
            })?;
        tables.push((spec.name, rows as u64));
    }
    conn.execute_batch(ARTICLE_META_VIEW)?;
    conn.execute_batch("CHECKPOINT;")?;
    conn.close().map_err(|(_, e)| e)?;
    Ok(tables)
}

fn sql_string(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

fn with_suffix(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(suffix);
    PathBuf::from(name)
}

fn remove_database_files(path: &Path) -> Result<()> {
    if path.exists() {
        fs::remove_file(path).with_context(|| format!("Failed to remove {}", path.display()))?;
    }
    remove_wal(path)
}

fn remove_wal(path: &Path) -> Result<()> {
    let wal = with_suffix(path, ".wal");
    if wal.exists() {
        fs::remove_file(&wal).with_context(|| format!("Failed to remove {}", wal.display()))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn write_merged_csvs(dir: &Path) {
        let rows = |csv_type: CsvType| -> &str {
            match csv_type {
                CsvType::Nodes => "1,\"O'Brien, \"\"Pat\"\"\",Page\n2,Back\\slash,Page\n",
                CsvType::Edges => "1,2,LINKS_TO\n2,1,SEE_ALSO\n",
                CsvType::Categories => "Science,Science,Category\n",
                CsvType::ArticleCategories => "1,Science,HAS_CATEGORY\n",
                _ => "",
            }
        };
        for &csv_type in CsvType::ALL {
            let header = csv_type.header().join(",");
            std::fs::write(
                dir.join(csv_type.file_name()),
                format!("{header}\n{}", rows(csv_type)),
            )
            .unwrap();
        }
        std::fs::write(
            dir.join(CONTENT_FILE),
            "{\"id\":1,\"title\":\"O'Brien\",\"abstract_text\":\"Lead.\",\
             \"categories\":[\"Science\"],\"sections\":[\"History\"],\"is_disambiguation\":true}\n\
             {\"id\":2,\"title\":\"Back\",\"abstract_text\":\"\"}\n",
        )
        .unwrap();
    }

    fn config_for(dir: &TempDir) -> LoadConfig {
        LoadConfig::new(dir.path().to_str().unwrap())
    }

    fn query_strings(db: &Path, sql: &str) -> Vec<String> {
        let conn = Connection::open(db).unwrap();
        let mut stmt = conn.prepare(sql).unwrap();
        stmt.query_map([], |row| row.get::<_, String>(0))
            .unwrap()
            .map(|r| r.unwrap())
            .collect()
    }

    #[test]
    fn load_creates_a_table_per_csv_and_keeps_awkward_titles() {
        let dir = TempDir::new().unwrap();
        write_merged_csvs(dir.path());

        let stats = run_load(&config_for(&dir)).unwrap();

        let counts: Vec<(&str, u64)> = stats.tables.clone();
        assert_eq!(counts[0], ("articles", 2));
        assert_eq!(counts[1], ("links", 2));
        assert_eq!(
            counts.len(),
            CsvType::ALL.len() + 1,
            "the CSVs and article_content"
        );
        assert_eq!(
            query_strings(&stats.db_path, "SELECT title FROM articles ORDER BY id"),
            vec!["O'Brien, \"Pat\"", "Back\\slash"]
        );
        assert_eq!(
            query_strings(&stats.db_path, "SELECT type FROM links ORDER BY src"),
            vec!["LINKS_TO", "SEE_ALSO"]
        );
        assert!(!with_suffix(&stats.db_path, ".tmp").exists());
    }

    fn write_infobox_csvs(dir: &Path) {
        std::fs::write(
            dir.join(INFOBOX_FIELDS_FILE),
            "article_id:int,box_idx:int,field_idx:int,infobox_type,infobox_type_raw,key,key_raw,value\n\
             1,0,0,programming language,Infobox programming language,influenced_by,influenced by,\
             \"{{plainlist|\n* [[C++]]\n}}\"\n\
             1,0,1,programming language,Infobox programming language,logo,logo,\n",
        )
        .unwrap();
        std::fs::write(
            dir.join(INFOBOX_TARGETS_FILE),
            "article_id:int,box_idx:int,field_idx:int,key,ord:int,target_title,dst:int\n\
             1,0,0,influenced_by,0,C++,2\n\
             1,0,0,influenced_by,1,Graydon Hoare,\n",
        )
        .unwrap();
    }

    #[test]
    fn infobox_tables_and_article_meta_load() {
        let dir = TempDir::new().unwrap();
        write_merged_csvs(dir.path());
        write_infobox_csvs(dir.path());
        let config = config_for(&dir);
        run_load(&config).unwrap();

        let conn = Connection::open(config.resolved_db_path()).unwrap();
        let (plainlist, logo): (String, String) = conn
            .query_row(
                "SELECT max(value) FILTER (key = 'influenced_by'), \
                        max(value) FILTER (key = 'logo') FROM infobox_fields",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(plainlist, "{{plainlist|\n* [[C++]]\n}}");
        assert_eq!(logo, "");
        let red_links: i64 = conn
            .query_row(
                "SELECT count(*) FROM infobox_field_targets WHERE dst IS NULL",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(red_links, 1);
        let disambiguation: bool = conn
            .query_row(
                "SELECT is_disambiguation FROM article_meta WHERE article_id = 1",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!(disambiguation);
    }

    #[test]
    fn load_refuses_half_of_the_infobox_pair() {
        let dir = TempDir::new().unwrap();
        write_merged_csvs(dir.path());
        write_infobox_csvs(dir.path());
        std::fs::remove_file(dir.path().join(INFOBOX_TARGETS_FILE)).unwrap();
        let config = config_for(&dir);
        let err = run_load(&config).unwrap_err();
        assert!(format!("{err:#}").contains("Only one of"), "{err:#}");
        assert!(!config.resolved_db_path().exists());
    }

    #[test]
    fn content_fills_left_out_fields_with_empty_values() {
        let dir = TempDir::new().unwrap();
        write_merged_csvs(dir.path());
        let db = run_load(&config_for(&dir)).unwrap().db_path;

        assert_eq!(
            query_strings(
                &db,
                "SELECT id || ' ' || len(categories) || ' ' || is_disambiguation \
                 FROM article_content ORDER BY id"
            ),
            vec!["1 1 true", "2 0 false"]
        );
    }

    #[test]
    fn load_includes_analytics_when_present() {
        let dir = TempDir::new().unwrap();
        write_merged_csvs(dir.path());
        std::fs::write(
            dir.path().join(ANALYTICS_FILE),
            "id:ID,pagerank:double,community:long,degree:int\n1,0.6,1,2\n2,0.4,1,2\n",
        )
        .unwrap();

        let stats = run_load(&config_for(&dir)).unwrap();

        assert_eq!(stats.tables.last(), Some(&("analytics", 2)));
    }

    #[test]
    fn load_refuses_to_replace_without_clean_and_replaces_with_it() {
        let dir = TempDir::new().unwrap();
        write_merged_csvs(dir.path());
        run_load(&config_for(&dir)).unwrap();

        let err = run_load(&config_for(&dir)).unwrap_err();
        assert!(err.to_string().contains("pass --clean"));

        let replace = LoadConfig {
            replace: true,
            ..config_for(&dir)
        };
        assert!(run_load(&replace).is_ok());
    }

    #[test]
    fn a_failed_load_keeps_the_old_database() {
        let dir = TempDir::new().unwrap();
        write_merged_csvs(dir.path());
        let db = run_load(&config_for(&dir)).unwrap().db_path;
        std::fs::write(
            dir.path().join("edges.csv"),
            ":START_ID,:END_ID,:TYPE\nx,2,LINKS_TO\n",
        )
        .unwrap();

        let replace = LoadConfig {
            replace: true,
            ..config_for(&dir)
        };
        assert!(run_load(&replace).is_err());

        assert_eq!(
            query_strings(&db, "SELECT type FROM links ORDER BY src"),
            vec!["LINKS_TO", "SEE_ALSO"]
        );
    }

    #[test]
    fn load_checks_inputs_before_touching_the_database() {
        let dir = TempDir::new().unwrap();
        write_merged_csvs(dir.path());
        std::fs::remove_file(dir.path().join("article_images.csv")).unwrap();
        std::fs::write(dir.path().join(DEFAULT_DB_FILE), "keep me").unwrap();

        let replace = LoadConfig {
            replace: true,
            ..config_for(&dir)
        };
        let err = run_load(&replace).unwrap_err();

        assert!(err.to_string().contains("article_images.csv"));
        assert_eq!(
            std::fs::read_to_string(dir.path().join(DEFAULT_DB_FILE)).unwrap(),
            "keep me"
        );
    }

    #[test]
    fn replace_removes_a_stale_wal_and_swaps_the_database_in() {
        let dir = TempDir::new().unwrap();
        write_merged_csvs(dir.path());
        let db = run_load(&config_for(&dir)).unwrap().db_path;
        let wal = with_suffix(&db, ".wal");
        std::fs::write(&wal, "stale").unwrap();

        let replace = LoadConfig {
            replace: true,
            ..config_for(&dir)
        };
        run_load(&replace).unwrap();

        assert!(!wal.exists());
        assert_eq!(
            query_strings(&db, "SELECT type FROM links ORDER BY src"),
            vec!["LINKS_TO", "SEE_ALSO"]
        );
    }
}
