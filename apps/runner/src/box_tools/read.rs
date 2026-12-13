use patina_execution::box_tools::{
    ErrorCode, LINE_PREVIEW_BYTES, LineEnding, READ_LINES, Read, ReadLine, SCAN_BYTES, ToolResult,
};

use super::{
    Page, Result, Scan, cursor, encoded_bytes, files, fingerprint, resume, revision, text_preview,
};

pub(super) fn page(scan: &Scan, root: &files::Root, input: &Read) -> Result<ToolResult> {
    let max_lines = input.max_lines.unwrap_or(READ_LINES);
    if !(1..=READ_LINES).contains(&max_lines)
        || input.start_line == Some(0)
        || (input.cursor.is_some() && input.start_line.is_some())
    {
        return Err(ErrorCode::InvalidRange);
    }
    let path = input.path.as_path();
    let data = files::bytes(scan, &mut root.file(path)?, SCAN_BYTES)?;
    if data.contains(&0) {
        return Err(ErrorCode::NotText);
    }
    let text = std::str::from_utf8(&data).map_err(|_| ErrorCode::NotText)?;
    let revision = revision(&data);
    let key = fingerprint(&[
        b"read",
        path.as_os_str().as_encoded_bytes(),
        revision.as_bytes(),
    ]);
    let (start, offset) = if let Some(position) = resume(input.cursor.as_deref(), &key)? {
        let offset =
            usize::try_from(position % LINE_FACTOR).map_err(|_| ErrorCode::InvalidCursor)?;
        (position / LINE_FACTOR, offset)
    } else {
        (input.start_line.unwrap_or(1), 0)
    };
    let mut output = Page::new(
        scan,
        max_lines,
        &ToolResult::Read {
            revision: revision.clone(),
            lines: Vec::new(),
            cursor: None,
            truncated: false,
        },
    );
    let mut next = None;
    for (line, raw) in (1..).zip(text.split_inclusive('\n')) {
        scan.check()?;
        if line < start {
            continue;
        }
        let (text, ending) = line_parts(raw);
        let byte_offset = if line == start { offset } else { 0 };
        let text = text.get(byte_offset..).ok_or(ErrorCode::InvalidCursor)?;
        let budget = if output.rows.is_empty() {
            output.remaining
        } else {
            usize::MAX
        };
        let mut row = ReadLine {
            line,
            byte_offset,
            text: String::new(),
            ending,
            truncated: false,
        };
        let (text, truncated) = text_preview(
            text,
            LINE_PREVIEW_BYTES,
            budget.saturating_sub(encoded_bytes(&row) - 1),
        );
        row.text.push_str(text);
        row.truncated = truncated;
        if !output.push(row) {
            if output.rows.is_empty() {
                return Err(ErrorCode::OutputLimit);
            }
            next = Some(read_cursor(&key, line, byte_offset)?);
            break;
        }
        if truncated {
            if text.is_empty() {
                return Err(ErrorCode::OutputLimit);
            }
            next = Some(read_cursor(&key, line, byte_offset + text.len())?);
            break;
        }
    }
    Ok(ToolResult::Read {
        revision,
        truncated: next.is_some() || output.rows.iter().any(|line| line.truncated),
        cursor: next,
        lines: output.rows,
    })
}

// The input cap bounds an offset within a line to fewer than 32 bits.
const LINE_FACTOR: u64 = 1 << 32;

fn read_cursor(key: &str, line: u64, offset: usize) -> Result<String> {
    let offset = u64::try_from(offset).map_err(|_| ErrorCode::InvalidCursor)?;
    Ok(cursor(key, line * LINE_FACTOR + offset))
}

pub(super) fn line_parts(raw: &str) -> (&str, LineEnding) {
    if let Some(text) = raw.strip_suffix("\r\n") {
        (text, LineEnding::CrLf)
    } else if let Some(text) = raw.strip_suffix('\n') {
        (text, LineEnding::Lf)
    } else {
        (raw, LineEnding::None)
    }
}
