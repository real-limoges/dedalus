//! Streaming `quick-xml` page parser, and `WikiReader`, which feeds it from a
//! bz2 dump (through `lbzip2` or `pbzip2` when one is on `PATH`).

use crate::models::{PageType, WikiPage};
use anyhow::{Context, Result};
use bzip2::read::MultiBzDecoder;
use quick_xml::XmlVersion;
use quick_xml::escape::unescape;
use quick_xml::events::Event;
use quick_xml::reader::Reader;
use std::borrow::Cow;
use std::fs::File;
use std::io::{BufReader, Read};
use std::process::{Child, ChildStdout, Command, Stdio};
use std::str;
use tracing::{info, warn};

#[cfg(test)]
use bzip2::Compression;
#[cfg(test)]
use bzip2::write::BzEncoder;
#[cfg(test)]
use std::io::Write;

enum DecompressSource {
    External(ChildStdout),
    InProcess(MultiBzDecoder<File>),
}

impl Read for DecompressSource {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        match self {
            Self::External(r) => r.read(buf),
            Self::InProcess(r) => r.read(buf),
        }
    }
}

/// An error ends iteration just like end of input, so callers that must not
/// accept truncated input check `error()` afterward.
pub struct PageParser<R: Read> {
    reader: Reader<BufReader<R>>,
    buf: Vec<u8>,
    /// Still escaped: quick-xml reports an entity as its own event, so the
    /// field is decoded once, at its closing tag.
    field_text: String,
    skip_text: bool,
    pub(crate) skip_timestamp: bool,
    reached_eof: bool,
    error: Option<String>,
}

#[derive(Clone, Copy, PartialEq)]
enum Field {
    Title,
    Id,
    Ns,
    Timestamp,
    Text,
}

/// Replaced at every `<page>`, so a malformed page cannot leak into the next.
#[derive(Default)]
struct PageFields {
    id: Option<u32>,
    title: Option<String>,
    text: Option<String>,
    redirect_target: Option<String>,
    ns: Option<i32>,
    timestamp: Option<String>,
}

impl PageFields {
    /// `<ns>` and `<redirect>` come before `<text>`, so a non-article's text
    /// is never decoded.
    fn may_be_article(&self) -> bool {
        self.redirect_target.is_none() && matches!(self.ns, None | Some(0))
    }

    fn into_page(self) -> Option<WikiPage> {
        let id = self.id?;
        let title = self.title?;
        let page_type = match (self.redirect_target, self.ns) {
            (Some(target), _) => PageType::Redirect(target),
            (None, Some(0)) => PageType::Article,
            (None, Some(_)) => PageType::Special,
            (None, None)
                if title.starts_with("File:")
                    || title.starts_with("Category:")
                    || title.starts_with("Template:") =>
            {
                PageType::Special
            }
            (None, None) => PageType::Article,
        };
        Some(WikiPage {
            id,
            title,
            page_type,
            text: self.text,
            ns: self.ns,
            timestamp: self.timestamp,
        })
    }
}

impl<R: Read> PageParser<R> {
    pub fn new(source: R, skip_text: bool) -> Self {
        let buf_reader = BufReader::with_capacity(256 * 1024, source);
        let mut xml_reader = Reader::from_reader(buf_reader);
        xml_reader.config_mut().check_end_names = false;
        Self {
            reader: xml_reader,
            buf: Vec::with_capacity(crate::config::BUFREADER_CAPACITY),
            field_text: String::new(),
            skip_text,
            skip_timestamp: false,
            reached_eof: false,
            error: None,
        }
    }

    pub fn skip_timestamp(mut self, val: bool) -> Self {
        self.skip_timestamp = val;
        self
    }

    #[must_use]
    pub fn error(&self) -> Option<&str> {
        self.error.as_deref()
    }

    #[must_use]
    pub fn reached_eof(&self) -> bool {
        self.reached_eof
    }
}

fn field_for(
    name: &str,
    fields: &PageFields,
    skip_text: bool,
    skip_timestamp: bool,
) -> Option<Field> {
    match name {
        "title" => Some(Field::Title),
        // Later <id>s belong to the revision and contributor.
        "id" if fields.id.is_none() => Some(Field::Id),
        "ns" => Some(Field::Ns),
        "timestamp" if !skip_timestamp => Some(Field::Timestamp),
        "text" if !skip_text && fields.may_be_article() => Some(Field::Text),
        _ => None,
    }
}

fn is_xml_whitespace(c: char) -> bool {
    matches!(c, ' ' | '\t' | '\r' | '\n')
}

/// Empty text, or an entity that cannot be decoded, leaves the field unset.
fn store_field(field: Field, escaped: &str, fields: &mut PageFields) {
    // Trimmed once per field: trimming each text event would drop the spaces
    // around an entity (`a &amp; b`).
    let escaped = escaped.trim_matches(is_xml_whitespace);
    if escaped.is_empty() {
        return;
    }
    match field {
        Field::Title => fields.title = unescape(escaped).ok().map(Cow::into_owned),
        Field::Id => fields.id = escaped.parse().ok(),
        Field::Ns => fields.ns = escaped.parse().ok(),
        Field::Timestamp => fields.timestamp = Some(escaped.to_string()),
        Field::Text => fields.text = unescape(escaped).ok().map(Cow::into_owned),
    }
}

/// Entities decoded: `AT&amp;T` becomes `AT&T`.
fn redirect_title(e: &quick_xml::events::BytesStart<'_>) -> Option<String> {
    let attr = e.try_get_attribute("title").ok()??;
    let title = match attr.normalized_value(XmlVersion::Implicit1_0) {
        Ok(value) => value.into_owned(),
        Err(_) => attr.value.into_owned(),
    };
    Some(title)
}

impl<R: Read> Iterator for PageParser<R> {
    type Item = WikiPage;

    fn next(&mut self) -> Option<Self::Item> {
        if self.reached_eof || self.error.is_some() {
            return None;
        }

        let mut fields = PageFields::default();
        let mut reading: Option<Field> = None;

        loop {
            // quick-xml appends to the buffer.
            self.buf.clear();
            match self.reader.read_event_into(&mut self.buf) {
                Ok(Event::Start(e)) => match e.name().as_ref() {
                    "page" => {
                        fields = PageFields::default();
                        reading = None;
                    }
                    "redirect" => fields.redirect_target = redirect_title(&e),
                    name => {
                        reading = field_for(name, &fields, self.skip_text, self.skip_timestamp);
                        self.field_text.clear();
                    }
                },

                Ok(Event::Empty(e)) => {
                    if e.name().as_ref() == "redirect" {
                        fields.redirect_target = redirect_title(&e);
                    }
                }

                Ok(Event::Text(e)) => {
                    if reading.is_some() {
                        self.field_text.push_str(&e);
                    }
                }

                // Kept in escaped form so the whole field decodes in one pass.
                Ok(Event::GeneralRef(e)) => {
                    if reading.is_some() {
                        self.field_text.push('&');
                        self.field_text.push_str(&e);
                        self.field_text.push(';');
                    }
                }

                Ok(Event::End(e)) => {
                    if let Some(field) = reading.take() {
                        store_field(field, &self.field_text, &mut fields);
                    }
                    if e.name().as_ref() == "page" {
                        let page = std::mem::take(&mut fields).into_page();
                        if page.is_some() {
                            return page;
                        }
                    }
                }

                Ok(Event::Eof) => {
                    self.reached_eof = true;
                    return None;
                }

                Err(e) => {
                    let position = self.reader.buffer_position();
                    warn!(position, error = ?e, "XML parse error");
                    self.error = Some(format!("XML parse error at byte {position}: {e}"));
                    return None;
                }

                _ => (),
            }
        }
    }
}

/// Prefers `lbzip2` or `pbzip2` (both parallel), otherwise `MultiBzDecoder`.
pub struct WikiReader {
    parser: PageParser<DecompressSource>,
    _child: Option<Child>,
}

fn find_decompressor() -> Option<&'static str> {
    ["lbzip2", "pbzip2"].into_iter().find(|cmd| {
        Command::new(cmd)
            .arg("--help")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .is_ok()
    })
}

fn spawn_decompressor(cmd: &str, path: &str) -> Result<Child> {
    Command::new(cmd)
        .arg("-dc")
        .arg(path)
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .with_context(|| format!("Failed to spawn {}", cmd))
}

impl WikiReader {
    pub fn new(path: &str, skip_text: bool) -> Result<Self> {
        if !std::path::Path::new(path).exists() {
            return Err(anyhow::anyhow!("Could not open file: {}", path));
        }

        let (source, child): (DecompressSource, Option<Child>) = if let Some(cmd) =
            find_decompressor()
        {
            match spawn_decompressor(cmd, path) {
                Ok(mut child) => {
                    let stdout = child
                        .stdout
                        .take()
                        .ok_or_else(|| anyhow::anyhow!("Failed to capture stdout from {}", cmd))?;
                    info!(decompressor = cmd, "Using external parallel decompressor");
                    (DecompressSource::External(stdout), Some(child))
                }
                Err(e) => {
                    warn!(error = %e, "External decompressor failed, falling back to in-process");
                    let file = File::open(path)
                        .with_context(|| format!("Could not open file: {}", path))?;
                    (DecompressSource::InProcess(MultiBzDecoder::new(file)), None)
                }
            }
        } else {
            let file =
                File::open(path).with_context(|| format!("Could not open file: {}", path))?;
            (DecompressSource::InProcess(MultiBzDecoder::new(file)), None)
        };

        let parser = PageParser::new(source, skip_text);

        Ok(Self {
            parser,
            _child: child,
        })
    }

    pub fn skip_timestamp(mut self, val: bool) -> Self {
        self.parser.skip_timestamp = val;
        self
    }

    #[cfg(test)]
    fn new_inprocess(path: &str, skip_text: bool) -> Result<Self> {
        let file = File::open(path).with_context(|| format!("Could not open file: {}", path))?;
        let source = DecompressSource::InProcess(MultiBzDecoder::new(file));
        let parser = PageParser::new(source, skip_text);

        Ok(Self {
            parser,
            _child: None,
        })
    }
}

impl WikiReader {
    /// Call after the loop over pages.
    /// A truncated dump looks like a clean end to the parser, so a nonzero
    /// decompressor exit fails here; stopping early is not an error.
    pub fn finish(mut self) -> Result<()> {
        if let Some(error) = self.parser.error() {
            anyhow::bail!("Dump could not be read to the end: {error}");
        }
        let Some(mut child) = self._child.take() else {
            return Ok(());
        };
        if !self.parser.reached_eof() {
            let _ = child.kill();
            let _ = child.wait();
            return Ok(());
        }
        let status = child
            .wait()
            .context("Failed to wait for the decompressor")?;
        if !status.success() {
            anyhow::bail!(
                "Decompressor exited with {status}; the dump may be truncated or corrupt"
            );
        }
        Ok(())
    }
}

impl Drop for WikiReader {
    fn drop(&mut self) {
        if let Some(ref mut child) = self._child {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

impl Iterator for WikiReader {
    type Item = WikiPage;

    fn next(&mut self) -> Option<Self::Item> {
        self.parser.next()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::NamedTempFile;

    fn create_bz2_xml(xml: &str) -> NamedTempFile {
        let mut encoder = BzEncoder::new(Vec::new(), Compression::fast());
        encoder.write_all(xml.as_bytes()).unwrap();
        let compressed = encoder.finish().unwrap();

        let mut tmp = NamedTempFile::new().unwrap();
        tmp.write_all(&compressed).unwrap();
        tmp.flush().unwrap();
        tmp
    }

    #[test]
    fn parse_single_article() {
        let xml = r#"<mediawiki>
            <page>
                <title>Rust</title>
                <id>1</id>
                <revision>
                    <id>100</id>
                    <text>Rust is a systems programming language.</text>
                </revision>
            </page>
        </mediawiki>"#;

        let tmp = create_bz2_xml(xml);
        let reader = WikiReader::new(tmp.path().to_str().unwrap(), false).unwrap();
        let pages: Vec<_> = reader.collect();

        assert_eq!(pages.len(), 1);
        assert_eq!(pages[0].id, 1);
        assert_eq!(pages[0].title, "Rust");
        assert!(matches!(pages[0].page_type, PageType::Article));
        assert_eq!(
            pages[0].text.as_deref(),
            Some("Rust is a systems programming language.")
        );
    }

    #[test]
    fn parse_skip_text_mode() {
        let xml = r#"<mediawiki>
            <page>
                <title>Rust</title>
                <id>1</id>
                <revision>
                    <id>100</id>
                    <text>This text should be skipped.</text>
                </revision>
            </page>
        </mediawiki>"#;

        let tmp = create_bz2_xml(xml);
        let reader = WikiReader::new(tmp.path().to_str().unwrap(), true).unwrap();
        let pages: Vec<_> = reader.collect();

        assert_eq!(pages.len(), 1);
        assert_eq!(pages[0].id, 1);
        assert!(pages[0].text.is_none());
    }

    #[test]
    fn parse_redirect_page() {
        let xml = r#"<mediawiki>
            <page>
                <title>Rust lang</title>
                <id>2</id>
                <redirect title="Rust (programming language)" />
                <revision>
                    <id>200</id>
                    <text>#REDIRECT [[Rust (programming language)]]</text>
                </revision>
            </page>
        </mediawiki>"#;

        let tmp = create_bz2_xml(xml);
        let reader = WikiReader::new(tmp.path().to_str().unwrap(), true).unwrap();
        let pages: Vec<_> = reader.collect();

        assert_eq!(pages.len(), 1);
        assert_eq!(pages[0].id, 2);
        assert_eq!(pages[0].title, "Rust lang");
        match &pages[0].page_type {
            PageType::Redirect(target) => {
                assert_eq!(target, "Rust (programming language)");
            }
            _ => panic!("Expected Redirect page type"),
        }
    }

    #[test]
    fn classify_special_pages() {
        let xml = r#"<mediawiki>
            <page>
                <title>File:Example.jpg</title>
                <id>10</id>
            </page>
            <page>
                <title>Category:Programming languages</title>
                <id>11</id>
            </page>
            <page>
                <title>Template:Infobox</title>
                <id>12</id>
            </page>
        </mediawiki>"#;

        let tmp = create_bz2_xml(xml);
        let reader = WikiReader::new(tmp.path().to_str().unwrap(), true).unwrap();
        let pages: Vec<_> = reader.collect();

        assert_eq!(pages.len(), 3);
        for page in &pages {
            assert!(
                matches!(page.page_type, PageType::Special),
                "Expected Special for '{}'",
                page.title
            );
        }
    }

    #[test]
    fn parse_multiple_pages() {
        let xml = r#"<mediawiki>
            <page>
                <title>Rust</title>
                <id>1</id>
                <revision><id>100</id><text>Article about Rust.</text></revision>
            </page>
            <page>
                <title>Python</title>
                <id>2</id>
                <revision><id>200</id><text>Article about Python.</text></revision>
            </page>
            <page>
                <title>JavaScript</title>
                <id>3</id>
                <revision><id>300</id><text>Article about JavaScript.</text></revision>
            </page>
        </mediawiki>"#;

        let tmp = create_bz2_xml(xml);
        let reader = WikiReader::new(tmp.path().to_str().unwrap(), false).unwrap();
        let pages: Vec<_> = reader.collect();

        assert_eq!(pages.len(), 3);
        assert_eq!(pages[0].title, "Rust");
        assert_eq!(pages[1].title, "Python");
        assert_eq!(pages[2].title, "JavaScript");
        assert_eq!(pages[0].id, 1);
        assert_eq!(pages[1].id, 2);
        assert_eq!(pages[2].id, 3);
    }

    #[test]
    fn first_id_tag_is_page_id() {
        let xml = r#"<mediawiki>
            <page>
                <title>Test</title>
                <id>42</id>
                <revision>
                    <id>99999</id>
                    <text>Content</text>
                </revision>
            </page>
        </mediawiki>"#;

        let tmp = create_bz2_xml(xml);
        let reader = WikiReader::new(tmp.path().to_str().unwrap(), false).unwrap();
        let pages: Vec<_> = reader.collect();

        assert_eq!(pages[0].id, 42);
    }

    #[test]
    fn parse_empty_dump() {
        let xml = r#"<mediawiki></mediawiki>"#;

        let tmp = create_bz2_xml(xml);
        let reader = WikiReader::new(tmp.path().to_str().unwrap(), false).unwrap();
        let pages: Vec<_> = reader.collect();

        assert!(pages.is_empty());
    }

    #[test]
    fn parse_mixed_page_types() {
        let xml = r#"<mediawiki>
            <page>
                <title>Regular Article</title>
                <id>1</id>
                <revision><id>100</id><text>Content</text></revision>
            </page>
            <page>
                <title>Old Name</title>
                <id>2</id>
                <redirect title="Regular Article" />
                <revision><id>200</id><text>#REDIRECT [[Regular Article]]</text></revision>
            </page>
            <page>
                <title>File:Photo.png</title>
                <id>3</id>
                <revision><id>300</id><text>File description</text></revision>
            </page>
        </mediawiki>"#;

        let tmp = create_bz2_xml(xml);
        let reader = WikiReader::new(tmp.path().to_str().unwrap(), true).unwrap();
        let pages: Vec<_> = reader.collect();

        assert_eq!(pages.len(), 3);
        assert!(matches!(pages[0].page_type, PageType::Article));
        assert!(matches!(pages[1].page_type, PageType::Redirect(_)));
        assert!(matches!(pages[2].page_type, PageType::Special));
    }

    #[test]
    fn text_is_kept_only_for_pages_that_may_be_articles() {
        let xml = r#"<mediawiki>
            <page>
                <title>Article</title><ns>0</ns><id>1</id>
                <revision><id>100</id><text>Body</text></revision>
            </page>
            <page>
                <title>Old Name</title><ns>0</ns><id>2</id>
                <redirect title="Article" />
                <revision><id>200</id><text>#REDIRECT [[Article]]</text></revision>
            </page>
            <page>
                <title>Template:Box</title><ns>10</ns><id>3</id>
                <revision><id>300</id><text>{{{1}}}</text></revision>
            </page>
        </mediawiki>"#;

        let tmp = create_bz2_xml(xml);
        let reader = WikiReader::new(tmp.path().to_str().unwrap(), false).unwrap();
        let pages: Vec<_> = reader.collect();

        assert_eq!(pages.len(), 3);
        assert_eq!(pages[0].text.as_deref(), Some("Body"));
        assert_eq!(
            pages[1].page_type,
            PageType::Redirect("Article".to_string())
        );
        assert_eq!(pages[1].text, None);
        assert_eq!(pages[2].page_type, PageType::Special);
        assert_eq!(pages[2].text, None);
    }

    #[test]
    fn parse_unicode_content() {
        let xml = r#"<mediawiki>
            <page>
                <title>日本語</title>
                <id>1</id>
                <revision><id>100</id><text>日本語の記事 with [[リンク]]</text></revision>
            </page>
        </mediawiki>"#;

        let tmp = create_bz2_xml(xml);
        let reader = WikiReader::new(tmp.path().to_str().unwrap(), false).unwrap();
        let pages: Vec<_> = reader.collect();

        assert_eq!(pages.len(), 1);
        assert_eq!(pages[0].title, "日本語");
        assert!(pages[0].text.as_deref().unwrap().contains("日本語の記事"));
    }

    #[test]
    fn parse_xml_entities_in_title() {
        let xml = r#"<mediawiki>
            <page>
                <title>AT&amp;T</title>
                <id>1</id>
            </page>
        </mediawiki>"#;

        let tmp = create_bz2_xml(xml);
        let reader = WikiReader::new(tmp.path().to_str().unwrap(), true).unwrap();
        let pages: Vec<_> = reader.collect();

        assert_eq!(pages.len(), 1);
        assert_eq!(pages[0].title, "AT&T");
    }

    #[test]
    fn entities_in_text_keep_surrounding_spaces() {
        let xml = r#"<mediawiki>
            <page>
                <title>Rock &amp; roll</title>
                <ns>0</ns>
                <id>1</id>
                <text>
                  Tom &amp; Jerry &lt;b&gt; caf&#233; &#x2014; end
                </text>
            </page>
        </mediawiki>"#;

        let tmp = create_bz2_xml(xml);
        let reader = WikiReader::new(tmp.path().to_str().unwrap(), false).unwrap();
        let pages: Vec<_> = reader.collect();

        assert_eq!(pages.len(), 1);
        assert_eq!(pages[0].title, "Rock & roll");
        assert_eq!(
            pages[0].text.as_deref(),
            Some("Tom & Jerry <b> café \u{2014} end")
        );
    }

    #[test]
    fn nonexistent_file_returns_error() {
        let result = WikiReader::new("/nonexistent/path.xml.bz2", false);
        assert!(result.is_err());
    }

    #[test]
    fn parse_with_inprocess_fallback() {
        let xml = r#"<mediawiki>
            <page>
                <title>Test</title>
                <id>1</id>
                <revision><id>100</id><text>Content here.</text></revision>
            </page>
        </mediawiki>"#;

        let tmp = create_bz2_xml(xml);
        let reader = WikiReader::new_inprocess(tmp.path().to_str().unwrap(), false).unwrap();
        let pages: Vec<_> = reader.collect();

        assert_eq!(pages.len(), 1);
        assert_eq!(pages[0].title, "Test");
        assert_eq!(pages[0].text.as_deref(), Some("Content here."));
    }

    #[test]
    fn page_parser_from_raw_xml() {
        let xml = b"<mediawiki>
            <page>
                <title>Direct</title>
                <id>99</id>
                <revision><id>1</id><text>Hello</text></revision>
            </page>
        </mediawiki>";

        let parser = PageParser::new(&xml[..], false);
        let pages: Vec<_> = parser.collect();

        assert_eq!(pages.len(), 1);
        assert_eq!(pages[0].id, 99);
        assert_eq!(pages[0].title, "Direct");
        assert_eq!(pages[0].text.as_deref(), Some("Hello"));
    }

    #[test]
    fn malformed_page_does_not_leak_into_the_next() {
        // The first page has no <id>, so it is skipped; its redirect target
        // and text must not be attached to the second page.
        let xml = b"<mediawiki>
            <page>
                <title>Broken</title>
                <ns>0</ns>
                <redirect title=\"Elsewhere\" />
                <revision><text>Broken text</text></revision>
            </page>
            <page>
                <title>Good</title>
                <ns>0</ns>
                <id>2</id>
                <revision><id>20</id><text>Good text</text></revision>
            </page>
        </mediawiki>";

        let pages: Vec<_> = PageParser::new(&xml[..], false).collect();

        assert_eq!(pages.len(), 1);
        assert_eq!(pages[0].id, 2);
        assert_eq!(pages[0].page_type, PageType::Article);
        assert_eq!(pages[0].text.as_deref(), Some("Good text"));
    }

    #[test]
    fn redirect_title_entities_are_decoded() {
        let xml = b"<mediawiki><page><title>ATT</title><ns>0</ns><id>1</id>
            <redirect title=\"AT&amp;T\" /></page></mediawiki>";
        let pages: Vec<_> = PageParser::new(&xml[..], true).collect();
        assert_eq!(pages[0].page_type, PageType::Redirect("AT&T".to_string()));
    }

    #[test]
    fn clean_end_has_no_error() {
        let xml = b"<mediawiki><page><title>A</title><id>1</id></page></mediawiki>";
        let mut parser = PageParser::new(&xml[..], true);
        assert_eq!(parser.by_ref().count(), 1);
        assert!(parser.reached_eof());
        assert!(parser.error().is_none());
    }

    #[test]
    fn read_error_is_reported_not_swallowed() {
        struct FailingReader;
        impl Read for FailingReader {
            fn read(&mut self, _buf: &mut [u8]) -> std::io::Result<usize> {
                Err(std::io::Error::other("disk on fire"))
            }
        }

        let mut parser = PageParser::new(FailingReader, true);
        assert_eq!(parser.by_ref().count(), 0);
        assert!(parser.error().is_some());
        assert!(!parser.reached_eof());
    }

    #[test]
    fn finish_reports_a_corrupt_bz2_dump() {
        let mut tmp = NamedTempFile::new().unwrap();
        tmp.write_all(b"BZh9 this is not really bzip2 data")
            .unwrap();
        tmp.flush().unwrap();

        let mut reader = WikiReader::new_inprocess(tmp.path().to_str().unwrap(), true).unwrap();
        assert_eq!(reader.by_ref().count(), 0);
        assert!(reader.finish().is_err());
    }
}
