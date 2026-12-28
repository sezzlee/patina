use std::fmt::Write as _;

use rmcp::model::CallToolResult;
use serde_json::{Map, Value};

use super::policy::url_allowed;

const MIN_VISIBLE_TEXT_CHARS: usize = 40;
const MIN_PDF_VISIBLE_CHARS_PER_PAGE: u64 = 20;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum FallbackReason {
    DirectImage,
    ScannedPdf,
    EmptyPage,
}

impl FallbackReason {
    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::DirectImage => "direct_image",
            Self::ScannedPdf => "scanned_pdf",
            Self::EmptyPage => "empty_page",
        }
    }
}

pub(super) struct ScrapeDocument {
    markdown: Option<String>,
    pub(super) screenshot: Option<String>,
    pub(super) status_code: Option<u64>,
    content_type: Option<String>,
    source_url: Option<String>,
    final_url: Option<String>,
    num_pages: Option<u64>,
    total_pages: Option<u64>,
}

impl ScrapeDocument {
    pub(super) fn has_allowed_url(&self, allowed_domains: &[String]) -> bool {
        [self.final_url.as_deref(), self.source_url.as_deref()]
            .into_iter()
            .flatten()
            .any(|url| !url.is_empty() && url_allowed(url, allowed_domains))
    }
}

pub(super) fn extract_firecrawl_document(rendered: &str) -> Option<ScrapeDocument> {
    let parsed: Value = serde_json::from_str(rendered).ok()?;
    match &parsed {
        Value::Object(map) => {
            let doc = map.get("data").and_then(Value::as_object).unwrap_or(map);
            Some(document_from_object(doc))
        }
        Value::Array(items) => {
            for item in items {
                if let Some(text) = item.get("text").and_then(Value::as_str)
                    && let Ok(Value::Object(map)) = serde_json::from_str::<Value>(text)
                {
                    let doc = map.get("data").and_then(Value::as_object).unwrap_or(&map);
                    return Some(document_from_object(doc));
                }
            }
            let mut joined = String::new();
            for item in items {
                if let Some(text) = item.get("text").and_then(Value::as_str) {
                    if !joined.is_empty() {
                        joined.push('\n');
                    }
                    joined.push_str(text);
                }
            }
            Some(ScrapeDocument {
                markdown: Some(joined),
                screenshot: None,
                status_code: None,
                content_type: None,
                source_url: None,
                final_url: None,
                num_pages: None,
                total_pages: None,
            })
        }
        _ => None,
    }
}

fn document_from_object(doc: &Map<String, Value>) -> ScrapeDocument {
    let metadata = doc.get("metadata").and_then(Value::as_object);
    let pdf_metadata = metadata
        .and_then(|meta| meta.get("pdfMetadata"))
        .and_then(Value::as_object)
        .or_else(|| doc.get("pdfMetadata").and_then(Value::as_object));
    let meta_str = |key: &str| {
        metadata
            .and_then(|meta| meta.get(key))
            .and_then(Value::as_str)
            .map(str::to_owned)
    };
    let meta_u64 = |key: &str| {
        metadata
            .and_then(|meta| meta.get(key))
            .and_then(Value::as_u64)
            .or_else(|| {
                pdf_metadata
                    .and_then(|meta| meta.get(key))
                    .and_then(Value::as_u64)
            })
    };
    ScrapeDocument {
        markdown: doc
            .get("markdown")
            .and_then(Value::as_str)
            .map(str::to_owned),
        screenshot: doc
            .get("screenshot")
            .and_then(Value::as_str)
            .map(str::to_owned),
        status_code: metadata
            .and_then(|meta| meta.get("statusCode"))
            .and_then(Value::as_u64),
        content_type: meta_str("contentType").or_else(|| {
            doc.get("contentType")
                .and_then(Value::as_str)
                .map(str::to_owned)
        }),
        source_url: meta_str("sourceURL"),
        final_url: meta_str("url"),
        num_pages: meta_u64("numPages"),
        total_pages: meta_u64("totalPages"),
    }
}

fn error_haystack(result: &CallToolResult) -> String {
    let mut out = String::new();
    for block in &result.content {
        if let Some(text) = block.as_text() {
            if !out.is_empty() {
                out.push('\n');
            }
            out.push_str(&text.text);
        }
    }
    if let Some(structured) = &result.structured_content {
        if !out.is_empty() {
            out.push('\n');
        }
        out.push_str(&structured.to_string());
    }
    out
}

pub(super) fn detect_error_fallback(result: &CallToolResult) -> Option<FallbackReason> {
    let text = error_haystack(result);
    if text.contains("SCRAPE_UNSUPPORTED_FILE_ERROR")
        && text.to_ascii_lowercase().contains("image/")
    {
        return Some(FallbackReason::DirectImage);
    }
    if text.contains("SCRAPE_PDF_OCR_REQUIRED") {
        return Some(FallbackReason::ScannedPdf);
    }
    if text.contains("SCRAPE_ALL_ENGINES_FAILED")
        && (text.contains("Engines tried: [pdf]")
            || text.contains("Engines tried: [playwright, fetch]"))
    {
        return Some(FallbackReason::EmptyPage);
    }
    None
}

pub(super) fn detect_document_fallback(doc: &ScrapeDocument) -> Option<FallbackReason> {
    if let Some(status) = doc.status_code
        && !(200..300).contains(&status)
        && status != 304
    {
        return None;
    }
    let content_type = doc.content_type.as_deref().map(|ct| {
        ct.split(';')
            .next()
            .unwrap_or(ct)
            .trim()
            .to_ascii_lowercase()
    });
    if matches!(
        content_type.as_deref(),
        Some("application/json" | "text/plain" | "text/csv" | "application/xml" | "text/xml")
    ) {
        return None;
    }
    if content_type
        .as_deref()
        .is_some_and(|ct| ct.starts_with("image/"))
    {
        return Some(FallbackReason::DirectImage);
    }
    let markdown = doc.markdown.as_deref().unwrap_or_default();
    let visible_chars = count_visible_text_chars(markdown);
    if content_type.as_deref() == Some("application/pdf") {
        let num_pages = doc.num_pages.or(doc.total_pages);
        let sparse_pages = num_pages.is_some_and(|pages| {
            pages >= 1
                && u64::try_from(visible_chars).unwrap_or(u64::MAX) / pages
                    < MIN_PDF_VISIBLE_CHARS_PER_PAGE
        });
        if visible_chars < MIN_VISIBLE_TEXT_CHARS || sparse_pages {
            return Some(FallbackReason::ScannedPdf);
        }
    }
    if markdown.trim().is_empty()
        || (visible_chars < MIN_VISIBLE_TEXT_CHARS && markdown.contains("!["))
    {
        return Some(FallbackReason::EmptyPage);
    }
    None
}

fn count_visible_text_chars(markdown: &str) -> usize {
    let without_images = strip_markdown_images(markdown);
    let without_urls = strip_bare_urls(&without_images);
    without_urls.chars().filter(|c| !c.is_whitespace()).count()
}

fn strip_markdown_images(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = String::with_capacity(input.len());
    let mut i = 0;
    let mut copy_from = 0;
    while i < bytes.len() {
        if bytes[i] == b'!'
            && bytes.get(i + 1) == Some(&b'[')
            && let Some(end) = markdown_image_end(bytes, i)
        {
            if let Some(prefix) = input.get(copy_from..i) {
                out.push_str(prefix);
            }
            i = end;
            copy_from = end;
            continue;
        }
        i += 1;
    }
    if let Some(tail) = input.get(copy_from..) {
        out.push_str(tail);
    }
    out
}

fn markdown_image_end(bytes: &[u8], start: usize) -> Option<usize> {
    let mut i = start + 2;
    let mut bracket_depth: usize = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'\\' => i += 2,
            b'[' => {
                bracket_depth += 1;
                i += 1;
            }
            b']' => {
                if bracket_depth == 0 {
                    break;
                }
                bracket_depth -= 1;
                i += 1;
            }
            _ => i += 1,
        }
    }
    if bytes.get(i) != Some(&b']') || bytes.get(i + 1) != Some(&b'(') {
        return None;
    }
    i += 2;
    let mut paren_depth: usize = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'\\' => i += 2,
            b'\n' | b'\r' => return None,
            b'(' => {
                paren_depth += 1;
                i += 1;
            }
            b')' => {
                if paren_depth == 0 {
                    return Some(i + 1);
                }
                paren_depth -= 1;
                i += 1;
            }
            _ => i += 1,
        }
    }
    None
}

fn strip_bare_urls(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut rest = input;
    while !rest.is_empty() {
        if rest.starts_with("http://") || rest.starts_with("https://") {
            let url_end = rest
                .find(|c: char| {
                    c.is_whitespace() || matches!(c, ')' | ']' | '>' | '"' | '\'' | '`')
                })
                .unwrap_or(rest.len());
            rest = &rest[url_end..];
            continue;
        }
        let next = [rest.find("http://"), rest.find("https://")]
            .into_iter()
            .flatten()
            .min();
        if let Some(offset) = next {
            out.push_str(&rest[..offset]);
            rest = &rest[offset..];
        } else {
            out.push_str(rest);
            break;
        }
    }
    out
}

pub(super) fn build_visual_caption(
    requested_url: &str,
    reason: FallbackReason,
    primary_doc: Option<&ScrapeDocument>,
    screenshot_doc: &ScrapeDocument,
    limit: usize,
) -> String {
    let source_url = screenshot_doc
        .final_url
        .as_deref()
        .filter(|s| !s.is_empty())
        .or_else(|| {
            screenshot_doc
                .source_url
                .as_deref()
                .filter(|s| !s.is_empty())
        })
        .or_else(|| {
            primary_doc.and_then(|doc| {
                doc.final_url
                    .as_deref()
                    .filter(|s| !s.is_empty())
                    .or_else(|| doc.source_url.as_deref().filter(|s| !s.is_empty()))
            })
        })
        .unwrap_or(requested_url);
    let content_type = screenshot_doc
        .content_type
        .as_deref()
        .filter(|s| !s.is_empty())
        .or_else(|| {
            primary_doc.and_then(|doc| doc.content_type.as_deref().filter(|s| !s.is_empty()))
        });

    let mut caption = format!(
        "Rendered page image for {source_url} (no usable text layer; fallback: {}).",
        reason.as_str()
    );
    if let Some(ct) = content_type {
        let _ = write!(caption, "\nContent-Type: {ct}");
    }
    if let Some(rendered_pages) = screenshot_doc.num_pages.filter(|&n| n >= 1) {
        let total_pages = screenshot_doc
            .total_pages
            .or_else(|| primary_doc.and_then(|doc| doc.total_pages.or(doc.num_pages)))
            .unwrap_or(rendered_pages)
            .max(rendered_pages);
        let _ = write!(
            caption,
            "\nRendered pages 1..={rendered_pages} of {total_pages}."
        );
    }
    if let Some(partial) = primary_doc
        .and_then(|doc| doc.markdown.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let _ = write!(caption, "\n\nPartial extracted text:\n{partial}");
    }
    let end = caption.floor_char_boundary(limit.min(caption.len()));
    caption.truncate(end);
    caption
}
