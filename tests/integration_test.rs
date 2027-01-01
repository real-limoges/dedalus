//! The whole pipeline, from bz2 XML through extraction, analytics and the DuckDB load.
//! Most tests share `sample_xml()`, so every expected value traces to one input:
//! 2 articles, 1 redirect ("Rust") and 2 special pages (a File and a Category).

use bzip2::Compression;
use bzip2::write::BzEncoder;
use dedalus::analytics::{self, AnalyticsConfig};
use dedalus::cache;
use dedalus::checkpoint::{self, CheckpointLoad, CheckpointManager, ResumePoint, RunIdentity};
use dedalus::csv_util::CsvType;
use dedalus::extract::{ExtractMode, ExtractionConfig, Reading, run_extraction};
use dedalus::index::WikiIndex;
use dedalus::infobox_tables::{self, INFOBOX_FIELDS_FILE, INFOBOX_TARGETS_FILE, InfoboxConfig};
use dedalus::load::{self, LoadConfig};
use dedalus::models::{ArticleBlob, PageType};
use dedalus::parser::WikiReader;
use std::io::Write;
use tempfile::{NamedTempFile, TempDir};

fn create_bz2_xml(xml: &str) -> NamedTempFile {
    let mut encoder = BzEncoder::new(Vec::new(), Compression::fast());
    encoder.write_all(xml.as_bytes()).unwrap();
    let compressed = encoder.finish().unwrap();

    let mut tmp = NamedTempFile::new().unwrap();
    tmp.write_all(&compressed).unwrap();
    tmp.flush().unwrap();
    tmp
}

fn sample_xml() -> &'static str {
    r#"<mediawiki>
        <page>
            <title>Rust (programming language)</title>
            <ns>0</ns>
            <id>1</id>
            <revision>
                <id>100</id>
                <timestamp>2024-01-15T10:30:00Z</timestamp>
                <text>{{Infobox programming language
| name = Rust
| designer = Graydon Hoare
}}
Rust is a systems programming language. See also [[Python (programming language)]] and [[C++|C plus plus]].

It was developed by [[Mozilla]].

[[File:Rust logo.svg|thumb|The Rust logo]]

[https://www.rust-lang.org Official website]

== History ==
Rust was first announced in 2010.

== See also ==
* [[Python (programming language)]]

== References ==
Some refs.

[[Category:Programming languages]]
[[Category:Systems programming languages]]</text>
            </revision>
        </page>
        <page>
            <title>Python (programming language)</title>
            <ns>0</ns>
            <id>2</id>
            <revision>
                <id>200</id>
                <timestamp>2024-02-20T14:00:00Z</timestamp>
                <text>Python is a high-level language. Related: [[Rust (programming language)]].

[[Category:Programming languages]]</text>
            </revision>
        </page>
        <page>
            <title>Rust</title>
            <ns>0</ns>
            <id>3</id>
            <redirect title="Rust (programming language)" />
            <revision>
                <id>300</id>
                <timestamp>2024-01-01T00:00:00Z</timestamp>
                <text>#REDIRECT [[Rust (programming language)]]</text>
            </revision>
        </page>
        <page>
            <title>File:Rust logo.svg</title>
            <ns>6</ns>
            <id>4</id>
            <revision>
                <id>400</id>
                <timestamp>2024-01-01T00:00:00Z</timestamp>
                <text>File description page</text>
            </revision>
        </page>
        <page>
            <title>Category:Programming languages</title>
            <ns>14</ns>
            <id>5</id>
            <revision>
                <id>500</id>
                <timestamp>2024-01-01T00:00:00Z</timestamp>
                <text>Category page</text>
            </revision>
        </page>
    </mediawiki>"#
}

/// Rust has two infoboxes; its links hit a plain title, a piped one, an anchor,
/// a redirect, a file, and two pages that are not in the dump.
fn infobox_xml() -> String {
    let page = |id: u32, title: &str, text: &str| {
        format!(
            "<page><title>{title}</title><ns>0</ns><id>{id}</id><revision><id>{id}00</id>\
             <timestamp>2024-01-0{id}T00:00:00Z</timestamp><text>{text}</text></revision></page>"
        )
    };
    let rust = "{{Infobox programming language\n\
                | name = Rust\n\
                | influenced_by = {{plainlist|\n\
                * [[C++]]\n\
                * [[Haskell (programming language)|Haskell]]\n\
                * [[OCaml#History|OCaml]]\n\
                * [[ML language]]\n\
                * [[File:Ferris.svg|20px]]\n\
                }}\n\
                | Designed by = [[Graydon Hoare|Graydon {{nowrap|Hoare}}]]\n\
                }}\n\
                {{Infobox software\n\
                | developer = [[Mozilla]]\n\
                }}\n\
                Rust is a language.";
    let redirect = "<page><title>ML language</title><ns>0</ns><id>6</id>\
                    <redirect title=\"ML (programming language)\" />\
                    <revision><id>600</id><timestamp>2024-01-06T00:00:00Z</timestamp>\
                    <text>#REDIRECT [[ML (programming language)]]</text></revision></page>";
    format!(
        "<mediawiki>{}{}{}{}{}{redirect}</mediawiki>",
        page(1, "Rust (programming language)", rust),
        page(2, "C++", "C++ is a language."),
        page(
            3,
            "Haskell (programming language)",
            "Haskell is a language."
        ),
        page(4, "OCaml", "OCaml is a language."),
        page(5, "ML (programming language)", "ML is a language."),
    )
}

fn make_config<'a>(
    input_path: &'a str,
    output_dir: &'a str,
    index: &'a WikiIndex,
    limit: Option<u64>,
    dry_run: bool,
) -> ExtractionConfig<'a> {
    let mode = if dry_run {
        ExtractMode::DryRun
    } else {
        ExtractMode::Fresh {
            checkpoint_mgr: CheckpointManager::new(
                RunIdentity::of(input_path, output_dir, false).unwrap(),
            ),
        }
    };
    ExtractionConfig {
        input_path,
        output_dir,
        index,
        limit,
        // Two pages per chunk, so the fixture spans several chunks.
        chunk_pages: 2,
        mode,
        reading: Reading::Sequential,
    }
}

// ---------------------------------------------------------------------------
// Parser integration tests
// ---------------------------------------------------------------------------

#[test]
fn parser_reads_all_pages() {
    let tmp = create_bz2_xml(sample_xml());
    let reader = WikiReader::new(tmp.path().to_str().unwrap(), true).unwrap();
    let pages: Vec<_> = reader.collect();
    assert_eq!(pages.len(), 5);
}

#[test]
fn parser_classifies_page_types() {
    let tmp = create_bz2_xml(sample_xml());
    let reader = WikiReader::new(tmp.path().to_str().unwrap(), true).unwrap();
    let pages: Vec<_> = reader.collect();

    assert!(matches!(pages[0].page_type, PageType::Article)); // Rust (programming language)
    assert!(matches!(pages[1].page_type, PageType::Article)); // Python (programming language)
    assert!(matches!(pages[2].page_type, PageType::Redirect(_))); // Rust -> redirect
    assert!(matches!(pages[3].page_type, PageType::Special)); // File: (ns=6)
    assert!(matches!(pages[4].page_type, PageType::Special)); // Category: (ns=14)
}

#[test]
fn parser_reads_text_when_not_skipped() {
    let tmp = create_bz2_xml(sample_xml());
    let reader = WikiReader::new(tmp.path().to_str().unwrap(), false).unwrap();
    let pages: Vec<_> = reader.collect();

    assert!(pages[0].text.is_some());
    assert!(
        pages[0]
            .text
            .as_ref()
            .unwrap()
            .contains("systems programming language")
    );
}

#[test]
fn parser_reads_timestamp() {
    let tmp = create_bz2_xml(sample_xml());
    let reader = WikiReader::new(tmp.path().to_str().unwrap(), true).unwrap();
    let pages: Vec<_> = reader.collect();

    assert_eq!(pages[0].timestamp.as_deref(), Some("2024-01-15T10:30:00Z"));
    assert_eq!(pages[1].timestamp.as_deref(), Some("2024-02-20T14:00:00Z"));
}

// ---------------------------------------------------------------------------
// Index integration tests
// ---------------------------------------------------------------------------

#[test]
fn index_builds_from_dump() {
    let tmp = create_bz2_xml(sample_xml());
    let index = WikiIndex::build(tmp.path().to_str().unwrap()).unwrap();

    assert_eq!(index.resolve_id("Rust (programming language)"), Some(1));
    assert_eq!(index.resolve_id("Python (programming language)"), Some(2));
}

#[test]
fn index_resolves_redirects() {
    let tmp = create_bz2_xml(sample_xml());
    let index = WikiIndex::build(tmp.path().to_str().unwrap()).unwrap();

    assert_eq!(index.resolve_id("Rust"), Some(1));
}

#[test]
fn index_returns_none_for_special_pages() {
    let tmp = create_bz2_xml(sample_xml());
    let index = WikiIndex::build(tmp.path().to_str().unwrap()).unwrap();

    assert_eq!(index.resolve_id("File:Rust logo.svg"), None);
    assert_eq!(index.resolve_id("Category:Programming languages"), None);
}

#[test]
fn index_returns_none_for_unknown() {
    let tmp = create_bz2_xml(sample_xml());
    let index = WikiIndex::build(tmp.path().to_str().unwrap()).unwrap();

    assert_eq!(index.resolve_id("Nonexistent Article"), None);
}

// ---------------------------------------------------------------------------
// End-to-end extraction tests
// ---------------------------------------------------------------------------

#[test]
fn extraction_produces_csv_files() {
    let tmp = create_bz2_xml(sample_xml());
    let output_dir = TempDir::new().unwrap();
    let index = WikiIndex::build(tmp.path().to_str().unwrap()).unwrap();

    let config = make_config(
        tmp.path().to_str().unwrap(),
        output_dir.path().to_str().unwrap(),
        &index,
        None,
        false,
    );
    let stats = run_extraction(&config).unwrap();

    // The redirect and the special pages are not articles.
    assert_eq!(stats.articles(), 2);

    let nodes_path = output_dir.path().join("nodes.csv");
    assert!(nodes_path.exists());
    let nodes_content = std::fs::read_to_string(&nodes_path).unwrap();
    let lines: Vec<&str> = nodes_content.trim().lines().collect();
    assert!(lines.len() >= 3); // header + 2 articles
    assert!(lines[0].contains("id:ID"));
    assert!(lines[0].contains("title"));
    assert!(lines[0].contains(":LABEL"));

    let edges_path = output_dir.path().join("edges.csv");
    assert!(edges_path.exists());
    let edges_content = std::fs::read_to_string(&edges_path).unwrap();
    let edge_lines: Vec<&str> = edges_content.trim().lines().collect();
    assert!(edge_lines[0].contains(":START_ID"));
    assert!(edge_lines[0].contains(":END_ID"));
    assert!(edge_lines[0].contains(":TYPE"));
}

#[test]
fn extraction_creates_edges() {
    let tmp = create_bz2_xml(sample_xml());
    let output_dir = TempDir::new().unwrap();
    let index = WikiIndex::build(tmp.path().to_str().unwrap()).unwrap();

    let config = make_config(
        tmp.path().to_str().unwrap(),
        output_dir.path().to_str().unwrap(),
        &index,
        None,
        false,
    );
    let stats = run_extraction(&config).unwrap();

    // Rust links to Python in its body and again under "See also"; Python
    // links back. C++ and Mozilla are not in the dump, so they are invalid.
    // The File: and Category: links are namespace links, never edges.
    assert_eq!(
        sorted_lines(&output_dir.path().join("edges.csv")),
        // Sorted, so the header (`:` sorts after digits) comes last.
        vec![
            "1,2,LINKS_TO",
            "1,2,SEE_ALSO",
            "2,1,LINKS_TO",
            ":START_ID,:END_ID,:TYPE",
        ]
    );
    assert_eq!(stats.invalid(), 2);
}

#[test]
fn extraction_writes_json_blobs() {
    let tmp = create_bz2_xml(sample_xml());
    let output_dir = TempDir::new().unwrap();
    let index = WikiIndex::build(tmp.path().to_str().unwrap()).unwrap();

    let config = make_config(
        tmp.path().to_str().unwrap(),
        output_dir.path().to_str().unwrap(),
        &index,
        None,
        false,
    );
    let stats = run_extraction(&config).unwrap();

    assert!(stats.blobs() >= 1);

    let blobs = read_blobs(output_dir.path());
    assert_eq!(blobs.len(), 2, "one line per article");
    assert_eq!(blobs[0].id, 1);
    assert_eq!(blobs[0].title, "Rust (programming language)");
    assert!(
        blobs[0]
            .abstract_text
            .contains("systems programming language")
    );
    assert!(!output_dir.path().join("blobs").exists());
}

#[test]
fn extraction_dry_run_writes_no_files() {
    let tmp = create_bz2_xml(sample_xml());
    let output_dir = TempDir::new().unwrap();
    let index = WikiIndex::build(tmp.path().to_str().unwrap()).unwrap();

    let config = make_config(
        tmp.path().to_str().unwrap(),
        output_dir.path().to_str().unwrap(),
        &index,
        None,
        true,
    );
    let stats = run_extraction(&config).unwrap();

    assert_eq!(stats.articles(), 2);

    assert_eq!(stats.blobs(), 2);
    assert!(!output_dir.path().join("content.jsonl").exists());
}

#[test]
fn extraction_writes_one_file_per_csv_type() {
    let tmp = create_bz2_xml(sample_xml());
    let dir = TempDir::new().unwrap();
    let input = tmp.path().to_str().unwrap();
    let index = WikiIndex::build(input).unwrap();
    run_extraction(&make_config(
        input,
        dir.path().to_str().unwrap(),
        &index,
        None,
        false,
    ))
    .unwrap();

    let mut written: Vec<String> = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|name| name.ends_with(".csv"))
        .collect();
    written.sort();
    let mut expected: Vec<String> = CsvType::ALL.iter().map(|t| t.file_name()).collect();
    expected.sort();
    assert_eq!(written, expected);
}

#[test]
fn two_runs_write_identical_output() {
    let tmp = create_bz2_xml(&chain_xml(20));
    let input = tmp.path().to_str().unwrap();
    let index = WikiIndex::build(input).unwrap();
    let (a, b) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    for dir in [&a, &b] {
        run_extraction(&make_config(
            input,
            dir.path().to_str().unwrap(),
            &index,
            None,
            false,
        ))
        .unwrap();
    }
    for name in CsvType::ALL
        .iter()
        .map(|t| t.file_name())
        .chain(["content.jsonl".to_string()])
    {
        assert_eq!(
            std::fs::read(a.path().join(&name)).unwrap(),
            std::fs::read(b.path().join(&name)).unwrap(),
            "{name} differs between runs"
        );
    }
}

#[test]
fn rows_come_out_in_dump_order() {
    let tmp = create_bz2_xml(&chain_xml(20));
    let input = tmp.path().to_str().unwrap();
    let index = WikiIndex::build(input).unwrap();
    let dir = TempDir::new().unwrap();
    run_extraction(&make_config(
        input,
        dir.path().to_str().unwrap(),
        &index,
        None,
        false,
    ))
    .unwrap();

    let nodes: String = (1..=20)
        .map(|id| format!("{id},Page {id},Page\n"))
        .collect();
    assert_eq!(
        std::fs::read_to_string(dir.path().join("nodes.csv")).unwrap(),
        format!("id:ID,title,:LABEL\n{nodes}"),
    );

    assert_eq!(
        std::fs::read_to_string(dir.path().join("categories.csv")).unwrap(),
        "id:ID(Category),name,:LABEL\n\
        Group 1,Group 1,Category\n\
        Group 2,Group 2,Category\n\
        Group 0,Group 0,Category\n"
    );

    let ids: Vec<u32> = read_blobs(dir.path()).iter().map(|blob| blob.id).collect();
    assert_eq!(ids, (1..=20).collect::<Vec<u32>>());
}

#[test]
fn extraction_respects_limit() {
    let tmp = create_bz2_xml(sample_xml());
    let output_dir = TempDir::new().unwrap();
    let index = WikiIndex::build(tmp.path().to_str().unwrap()).unwrap();

    let config = make_config(
        tmp.path().to_str().unwrap(),
        output_dir.path().to_str().unwrap(),
        &index,
        Some(1),
        true,
    );
    let stats = run_extraction(&config).unwrap();

    // The limit counts pages of every type, not articles.
    assert!(stats.articles() <= 1);
}

#[test]
fn nodes_csv_has_typed_headers_and_numeric_ids() {
    let tmp = create_bz2_xml(sample_xml());
    let output_dir = TempDir::new().unwrap();
    let index = WikiIndex::build(tmp.path().to_str().unwrap()).unwrap();

    let config = make_config(
        tmp.path().to_str().unwrap(),
        output_dir.path().to_str().unwrap(),
        &index,
        None,
        false,
    );
    run_extraction(&config).unwrap();

    let nodes_path = output_dir.path().join("nodes.csv");
    let mut rdr = csv::Reader::from_path(&nodes_path).unwrap();

    let headers = rdr.headers().unwrap();
    assert_eq!(headers.get(0).unwrap(), "id:ID");
    assert_eq!(headers.get(1).unwrap(), "title");
    assert_eq!(headers.get(2).unwrap(), ":LABEL");

    for record in rdr.records() {
        let record = record.unwrap();
        // The id must parse as a number.
        record.get(0).unwrap().parse::<u32>().unwrap();
        assert!(!record.get(1).unwrap().is_empty());
        assert_eq!(record.get(2).unwrap(), "Page");
    }
}

#[test]
fn edges_csv_has_typed_headers_and_known_types() {
    let tmp = create_bz2_xml(sample_xml());
    let output_dir = TempDir::new().unwrap();
    let index = WikiIndex::build(tmp.path().to_str().unwrap()).unwrap();

    let config = make_config(
        tmp.path().to_str().unwrap(),
        output_dir.path().to_str().unwrap(),
        &index,
        None,
        false,
    );
    run_extraction(&config).unwrap();

    let edges_path = output_dir.path().join("edges.csv");
    let mut rdr = csv::Reader::from_path(&edges_path).unwrap();

    let headers = rdr.headers().unwrap();
    assert_eq!(headers.get(0).unwrap(), ":START_ID");
    assert_eq!(headers.get(1).unwrap(), ":END_ID");
    assert_eq!(headers.get(2).unwrap(), ":TYPE");

    for record in rdr.records() {
        let record = record.unwrap();
        // Both ids must parse as numbers.
        record.get(0).unwrap().parse::<u32>().unwrap();
        record.get(1).unwrap().parse::<u32>().unwrap();
        let edge_type = record.get(2).unwrap();
        assert!(
            edge_type == "LINKS_TO" || edge_type == "SEE_ALSO",
            "Unexpected edge type: {}",
            edge_type
        );
    }
}

// ---------------------------------------------------------------------------
// Feature tests
// ---------------------------------------------------------------------------

#[test]
fn extraction_produces_category_files() {
    let tmp = create_bz2_xml(sample_xml());
    let output_dir = TempDir::new().unwrap();
    let index = WikiIndex::build(tmp.path().to_str().unwrap()).unwrap();

    let config = make_config(
        tmp.path().to_str().unwrap(),
        output_dir.path().to_str().unwrap(),
        &index,
        None,
        false,
    );
    let stats = run_extraction(&config).unwrap();

    let cats_path = output_dir.path().join("categories.csv");
    assert!(cats_path.exists());
    let mut rdr = csv::Reader::from_path(&cats_path).unwrap();
    let headers = rdr.headers().unwrap();
    assert_eq!(headers.get(0).unwrap(), "id:ID(Category)");
    assert_eq!(headers.get(1).unwrap(), "name");
    assert_eq!(headers.get(2).unwrap(), ":LABEL");

    let cat_edges_path = output_dir.path().join("article_categories.csv");
    assert!(cat_edges_path.exists());
    let mut rdr = csv::Reader::from_path(&cat_edges_path).unwrap();
    let headers = rdr.headers().unwrap();
    assert_eq!(headers.get(0).unwrap(), ":START_ID");
    assert_eq!(headers.get(1).unwrap(), ":END_ID(Category)");
    assert_eq!(headers.get(2).unwrap(), ":TYPE");

    assert!(stats.categories() >= 2); // "Programming languages", "Systems programming languages"
    assert!(stats.category_edges() >= 3); // Rust has 2, Python has 1
}

#[test]
fn extraction_produces_images_csv() {
    let tmp = create_bz2_xml(sample_xml());
    let output_dir = TempDir::new().unwrap();
    let index = WikiIndex::build(tmp.path().to_str().unwrap()).unwrap();

    let config = make_config(
        tmp.path().to_str().unwrap(),
        output_dir.path().to_str().unwrap(),
        &index,
        None,
        false,
    );
    let stats = run_extraction(&config).unwrap();

    let image_nodes_path = output_dir.path().join("image_nodes.csv");
    assert!(image_nodes_path.exists());
    let mut rdr = csv::Reader::from_path(&image_nodes_path).unwrap();
    let headers = rdr.headers().unwrap();
    assert_eq!(headers.get(0).unwrap(), "id:ID(Image)");
    assert_eq!(headers.get(1).unwrap(), "filename");

    let article_images_path = output_dir.path().join("article_images.csv");
    assert!(article_images_path.exists());
    let mut rdr = csv::Reader::from_path(&article_images_path).unwrap();
    let headers = rdr.headers().unwrap();
    assert_eq!(headers.get(0).unwrap(), ":START_ID");
    assert_eq!(headers.get(1).unwrap(), ":END_ID(Image)");

    assert!(stats.images() >= 1); // Rust logo.svg
}

#[test]
fn extraction_produces_external_links_csv() {
    let tmp = create_bz2_xml(sample_xml());
    let output_dir = TempDir::new().unwrap();
    let index = WikiIndex::build(tmp.path().to_str().unwrap()).unwrap();

    let config = make_config(
        tmp.path().to_str().unwrap(),
        output_dir.path().to_str().unwrap(),
        &index,
        None,
        false,
    );
    let stats = run_extraction(&config).unwrap();

    let extlink_nodes_path = output_dir.path().join("external_link_nodes.csv");
    assert!(extlink_nodes_path.exists());
    let mut rdr = csv::Reader::from_path(&extlink_nodes_path).unwrap();
    let headers = rdr.headers().unwrap();
    assert_eq!(headers.get(0).unwrap(), "id:ID(ExternalLink)");
    assert_eq!(headers.get(1).unwrap(), "url");

    let article_extlinks_path = output_dir.path().join("article_external_links.csv");
    assert!(article_extlinks_path.exists());
    let mut rdr = csv::Reader::from_path(&article_extlinks_path).unwrap();
    let headers = rdr.headers().unwrap();
    assert_eq!(headers.get(0).unwrap(), ":START_ID");
    assert_eq!(headers.get(1).unwrap(), ":END_ID(ExternalLink)");

    assert!(stats.external_links() >= 1); // rust-lang.org
}

#[test]
fn blob_contains_enriched_data() {
    let tmp = create_bz2_xml(sample_xml());
    let output_dir = TempDir::new().unwrap();
    let index = WikiIndex::build(tmp.path().to_str().unwrap()).unwrap();

    let config = make_config(
        tmp.path().to_str().unwrap(),
        output_dir.path().to_str().unwrap(),
        &index,
        None,
        false,
    );
    run_extraction(&config).unwrap();

    let blob = read_blobs(output_dir.path()).remove(0);

    assert!(!blob.categories.is_empty());
    assert!(
        blob.categories
            .contains(&"Programming languages".to_string())
    );

    assert!(!blob.infoboxes.is_empty());
    assert!(
        blob.infoboxes[0]
            .infobox_type
            .contains("Infobox programming language")
    );

    assert!(!blob.sections.is_empty());
    assert!(blob.sections.contains(&"History".to_string()));

    assert!(blob.timestamp.is_some());
    assert_eq!(blob.timestamp.as_deref(), Some("2024-01-15T10:30:00Z"));

    assert!(!blob.is_disambiguation);
}

#[test]
fn extraction_finds_see_also_edges() {
    let tmp = create_bz2_xml(sample_xml());
    let output_dir = TempDir::new().unwrap();
    let index = WikiIndex::build(tmp.path().to_str().unwrap()).unwrap();

    let config = make_config(
        tmp.path().to_str().unwrap(),
        output_dir.path().to_str().unwrap(),
        &index,
        None,
        false,
    );
    let stats = run_extraction(&config).unwrap();

    assert!(stats.see_also_edges() >= 1);

    let edges_path = output_dir.path().join("edges.csv");
    let content = std::fs::read_to_string(&edges_path).unwrap();
    assert!(content.contains("SEE_ALSO"));
}

#[test]
fn edges_exclude_namespace_links() {
    let tmp = create_bz2_xml(sample_xml());
    let output_dir = TempDir::new().unwrap();
    let index = WikiIndex::build(tmp.path().to_str().unwrap()).unwrap();

    let config = make_config(
        tmp.path().to_str().unwrap(),
        output_dir.path().to_str().unwrap(),
        &index,
        None,
        false,
    );
    run_extraction(&config).unwrap();

    // Rust links to the File: page (id 4) and the Category: page (id 5).
    let mut rdr = csv::Reader::from_path(output_dir.path().join("edges.csv")).unwrap();
    for record in rdr.records() {
        let target: u32 = record.unwrap().get(1).unwrap().parse().unwrap();
        assert!(
            target == 1 || target == 2,
            "edge to non-article page {target}"
        );
    }
}

#[test]
fn abstract_is_the_lead_without_infobox_or_later_sections() {
    let tmp = create_bz2_xml(sample_xml());
    let output_dir = TempDir::new().unwrap();
    let index = WikiIndex::build(tmp.path().to_str().unwrap()).unwrap();
    let config = make_config(
        tmp.path().to_str().unwrap(),
        output_dir.path().to_str().unwrap(),
        &index,
        None,
        false,
    );
    run_extraction(&config).unwrap();

    let blob = read_blobs(output_dir.path()).remove(0);

    assert!(
        blob.abstract_text
            .starts_with("Rust is a systems programming language."),
        "abstract: {:?}",
        blob.abstract_text
    );
    for leaked in ["Infobox", "Graydon", "first announced", "Some refs", "[["] {
        assert!(
            !blob.abstract_text.contains(leaked),
            "abstract contains {leaked:?}: {:?}",
            blob.abstract_text
        );
    }
}

// ---------------------------------------------------------------------------
// Resume tests
// ---------------------------------------------------------------------------

/// Each page links to the next and has one of three categories, so every chunk writes every row type.
fn chain_xml(n: u32) -> String {
    let pages: String = (1..=n)
        .map(|id| {
            let next = id % n + 1;
            let group = id % 3;
            format!(
                "<page><title>Page {id}</title><ns>0</ns><id>{id}</id>\
                 <revision><id>{rev}</id><text>Links to [[Page {next}]]. \
                 [[Category:Group {group}]]</text></revision></page>",
                rev = id * 10
            )
        })
        .collect();
    format!("<mediawiki>{pages}</mediawiki>")
}

fn sorted_lines(path: &std::path::Path) -> Vec<String> {
    let mut lines: Vec<String> = std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(str::to_string)
        .collect();
    lines.sort();
    lines
}

fn read_blobs(dir: &std::path::Path) -> Vec<ArticleBlob> {
    std::fs::read_to_string(dir.join("content.jsonl"))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

#[test]
fn resume_after_a_crash_matches_an_uninterrupted_run() {
    let tmp = create_bz2_xml(&chain_xml(20));
    let input = tmp.path().to_str().unwrap();
    let index = WikiIndex::build(input).unwrap();

    let full_dir = TempDir::new().unwrap();
    let full_out = full_dir.path().to_str().unwrap();
    run_extraction(&make_config(input, full_out, &index, None, false)).unwrap();

    // First attempt: checkpoints every 2 pages, stopped by --limit at 9 pages.
    // Page 9 is written but no checkpoint covers it, as after a crash.
    let dir = TempDir::new().unwrap();
    let out = dir.path().to_str().unwrap();
    let identity = RunIdentity::of(input, out, false).unwrap();
    let first = make_config(input, out, &index, Some(9), false);
    run_extraction(&first).unwrap();

    // A crash mid-write also leaves a torn last row.
    for name in ["nodes.csv", "categories.csv"] {
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(dir.path().join(name))
            .unwrap();
        file.write_all(b"99,Torn").unwrap();
    }

    let cp = match checkpoint::load_if_valid(&identity).unwrap() {
        CheckpointLoad::Valid(checkpoint) => checkpoint,
        other => panic!("expected a valid checkpoint, got {other:?}"),
    };
    assert_eq!(cp.resume_point, ResumePoint::AfterPages(8));
    // Counts the eight pages on disk, not the ninth a worker was processing.
    assert_eq!(cp.stats.articles_processed, 8);
    assert_eq!(cp.stats.blobs_written, 8);

    let second = ExtractionConfig {
        mode: ExtractMode::Resume {
            checkpoint: cp,
            checkpoint_mgr: CheckpointManager::new(identity),
        },
        ..make_config(input, out, &index, None, false)
    };
    let stats = run_extraction(&second).unwrap();

    assert_eq!(stats.articles(), 20);
    for name in CsvType::ALL
        .iter()
        .map(|t| t.file_name())
        .chain(["content.jsonl".to_string()])
    {
        assert_eq!(
            std::fs::read(full_dir.path().join(&name)).unwrap(),
            std::fs::read(dir.path().join(&name)).unwrap(),
            "{name} differs after resume"
        );
    }
}

#[test]
fn limit_stops_reading_and_is_exact_across_chunks() {
    let tmp = create_bz2_xml(&chain_xml(20));
    let input = tmp.path().to_str().unwrap();
    let index = WikiIndex::build(input).unwrap();
    let dir = TempDir::new().unwrap();

    let stats = run_extraction(&make_config(
        input,
        dir.path().to_str().unwrap(),
        &index,
        Some(7),
        false,
    ))
    .unwrap();

    assert_eq!(stats.articles(), 7);
    let nodes = sorted_lines(&dir.path().join("nodes.csv"));
    assert_eq!(nodes.len(), 8, "header plus 7 rows");
    assert!(nodes.contains(&"7,Page 7,Page".to_string()));
    assert!(!nodes.contains(&"8,Page 8,Page".to_string()));
}

// ---------------------------------------------------------------------------
// End to end: extract -> analytics -> load
// ---------------------------------------------------------------------------

#[test]
fn extraction_round_trips_into_duckdb() {
    let tmp = create_bz2_xml(sample_xml());
    let input = tmp.path().to_str().unwrap();
    let index = WikiIndex::build(input).unwrap();
    let dir = TempDir::new().unwrap();
    let out = dir.path().to_str().unwrap();

    run_extraction(&make_config(input, out, &index, None, false)).unwrap();
    let analytics_stats = analytics::run_analytics(&AnalyticsConfig {
        output_dir: out.to_string(),
        ..Default::default()
    })
    .unwrap();
    let load_stats = load::run_load(&LoadConfig::new(out)).unwrap();

    assert_eq!(analytics_stats.node_count, 2);
    assert_eq!(analytics_stats.edge_count, 2, "LINKS_TO only");

    let db = duckdb::Connection::open(&load_stats.db_path).unwrap();
    let query = |sql: &str| -> Vec<String> {
        let mut stmt = db.prepare(sql).unwrap();
        stmt.query_map([], |row| row.get::<_, String>(0))
            .unwrap()
            .map(|r| r.unwrap())
            .collect()
    };
    assert_eq!(
        query("SELECT title FROM articles ORDER BY id"),
        vec![
            "Rust (programming language)",
            "Python (programming language)"
        ]
    );
    assert_eq!(
        query("SELECT src || '->' || dst || ' ' || type FROM links ORDER BY ALL"),
        vec!["1->2 LINKS_TO", "1->2 SEE_ALSO", "2->1 LINKS_TO"]
    );
    assert_eq!(
        query("SELECT DISTINCT category_id FROM article_categories ORDER BY ALL"),
        vec!["Programming languages", "Systems programming languages"]
    );
    assert_eq!(
        query("SELECT unnest(categories) FROM article_content WHERE id = 1"),
        vec!["Programming languages", "Systems programming languages"]
    );
    let rank_sum: f64 = db
        .query_row("SELECT sum(pagerank) FROM analytics", [], |row| row.get(0))
        .unwrap();
    assert!((rank_sum - 1.0).abs() < 1e-9, "ranks sum to {rank_sum}");
}

#[test]
fn infoboxes_round_trip_into_duckdb() {
    let tmp = create_bz2_xml(&infobox_xml());
    let input = tmp.path().to_str().unwrap();
    let index = WikiIndex::build(input).unwrap();
    let dir = TempDir::new().unwrap();
    let out = dir.path().to_str().unwrap();
    cache::save_index(&index, input, out).unwrap();

    run_extraction(&make_config(input, out, &index, None, false)).unwrap();
    let stats = infobox_tables::run_infoboxes(&InfoboxConfig {
        input: input.to_string(),
        output_dir: out.to_string(),
    })
    .unwrap();
    assert_eq!(stats.field_rows, 4);
    let load_stats = load::run_load(&LoadConfig::new(out)).unwrap();

    let db = duckdb::Connection::open(&load_stats.db_path).unwrap();
    let mut stmt = db
        .prepare(
            "SELECT t.box_idx || ' ' || f.infobox_type || ' ' || t.key || ' ' || t.ord || ' ' \
                    || t.target_title || ' ' || coalesce(t.dst::VARCHAR, 'NULL') \
             FROM infobox_field_targets t \
             JOIN infobox_fields f USING (article_id, box_idx, field_idx) \
             ORDER BY t.box_idx, t.key, t.ord",
        )
        .unwrap();
    let rows: Vec<String> = stmt
        .query_map([], |row| row.get(0))
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(
        rows,
        [
            "0 programming language designed_by 0 Graydon Hoare NULL",
            "0 programming language influenced_by 0 C++ 2",
            "0 programming language influenced_by 1 Haskell (programming language) 3",
            "0 programming language influenced_by 2 OCaml 4",
            "0 programming language influenced_by 3 ML language 5",
            "1 software developer 0 Mozilla NULL",
        ]
    );
    let meta_rows: i64 = db
        .query_row("SELECT count(*) FROM article_meta", [], |row| row.get(0))
        .unwrap();
    assert_eq!(meta_rows, 5, "one per article with text");
}

#[test]
fn a_fresh_extraction_removes_stale_infobox_csvs() {
    let tmp = create_bz2_xml(sample_xml());
    let input = tmp.path().to_str().unwrap();
    let index = WikiIndex::build(input).unwrap();
    let dir = TempDir::new().unwrap();
    for name in [INFOBOX_FIELDS_FILE, INFOBOX_TARGETS_FILE] {
        std::fs::write(dir.path().join(name), "stale\n").unwrap();
    }
    run_extraction(&make_config(
        input,
        dir.path().to_str().unwrap(),
        &index,
        None,
        false,
    ))
    .unwrap();
    for name in [INFOBOX_FIELDS_FILE, INFOBOX_TARGETS_FILE] {
        assert!(!dir.path().join(name).exists(), "{name} survived");
    }
}
