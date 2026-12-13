use std::{
    io,
    path::{Path, PathBuf},
    rc::Rc,
};

use globset::{GlobBuilder, GlobMatcher};
use grep_matcher::Matcher;
use grep_regex::{RegexMatcher, RegexMatcherBuilder};
use grep_searcher::{Searcher, SearcherBuilder, Sink, SinkMatch};
use ignore::{
    Match,
    gitignore::{Gitignore, GitignoreBuilder},
};
use patina_execution::box_tools::{
    ErrorCode, GLOB_PATHS, GREP_MATCHES, GREP_PREVIEW_BYTES, Glob, Grep, GrepMatch,
    IGNORE_FILE_BYTES, PATH_BYTES, PATTERN_BYTES, SCAN_BYTES, SCAN_PATHS, ToolResult,
};
use rustix::fs::{AtFlags, Dir, FileType, statat};

use super::{
    Page, Result, Scan, cursor, encoded_bytes, files, fingerprint, read::line_parts, resume,
    text_preview,
};

pub(super) fn glob(scan: &Scan, root: &files::Root, input: &Glob) -> Result<ToolResult> {
    let pattern = compile_glob(&input.pattern)?;
    let scope = input.path.as_path();
    let key = fingerprint(&[
        b"glob",
        scope.as_os_str().as_encoded_bytes(),
        input.pattern.as_bytes(),
    ]);
    let start = resume(input.cursor.as_deref(), &key)?.unwrap_or(0);
    let (candidates, scan_limited) = candidates(scan, root, scope, &pattern, false)?;
    let mut page = Page::new(
        scan,
        GLOB_PATHS,
        &ToolResult::Glob {
            paths: Vec::new(),
            cursor: None,
            truncated: false,
            scan_limited: false,
        },
    );
    let mut next = None;
    for (index, path) in (0..).zip(candidates) {
        scan.check()?;
        if index < start {
            continue;
        }
        match root.check_file(Path::new(&path)) {
            Ok(()) => {}
            Err(ErrorCode::NotFound | ErrorCode::InvalidPath | ErrorCode::UnsupportedFile) => {
                continue;
            }
            Err(error) => return Err(error),
        }
        if !page.push(path) {
            if page.rows.is_empty() {
                return Err(ErrorCode::OutputLimit);
            }
            next = Some(cursor(&key, index));
            break;
        }
    }
    Ok(ToolResult::Glob {
        paths: page.rows,
        truncated: next.is_some() || scan_limited,
        cursor: next,
        scan_limited,
    })
}

pub(super) fn grep(scan: &Scan, root: &files::Root, input: &Grep) -> Result<ToolResult> {
    if input.pattern.len() > PATTERN_BYTES {
        return Err(ErrorCode::InvalidPattern);
    }
    let matcher = RegexMatcherBuilder::new()
        .fixed_strings(input.literal)
        .crlf(true)
        .size_limit(SCAN_BYTES)
        .build(&input.pattern)
        .map_err(|_| ErrorCode::InvalidPattern)?;
    let scope = input.path.as_path();
    let include = input.include.as_deref().unwrap_or("**");
    let path_pattern = compile_glob(include)?;
    let key = fingerprint(&[
        b"grep",
        scope.as_os_str().as_encoded_bytes(),
        input.pattern.as_bytes(),
        include.as_bytes(),
        &[u8::from(input.literal)],
    ]);
    let start = resume(input.cursor.as_deref(), &key)?.unwrap_or(0);
    let (candidates, mut scan_limited) =
        candidates(scan, root, scope, &path_pattern, !include.contains('/'))?;
    let mut remaining = SCAN_BYTES;
    let mut page = Page::new(
        scan,
        GREP_MATCHES,
        &ToolResult::Grep {
            matches: Vec::new(),
            cursor: None,
            truncated: false,
            scan_limited: false,
        },
    );
    let mut index = 0;
    let mut full = false;
    let mut searcher = SearcherBuilder::new()
        .line_terminator(grep_matcher::LineTerminator::crlf())
        .bom_sniffing(false)
        .heap_limit(Some(SCAN_BYTES))
        .build();
    for path in &candidates {
        scan.check()?;
        let explicit = Path::new(path) == scope;
        let mut file = match root.file(Path::new(path)) {
            Ok(file) => file,
            Err(ErrorCode::NotFound | ErrorCode::InvalidPath | ErrorCode::UnsupportedFile)
                if !explicit =>
            {
                continue;
            }
            Err(error) => return Err(error),
        };
        let (mut data, partial) = files::prefix(scan, &mut file, remaining)?;
        remaining -= data.len();
        if partial {
            scan_limited = true;
            // A partial final line could create false end-of-line matches.
            let complete = data
                .iter()
                .rposition(|byte| *byte == b'\n')
                .map_or(0, |end| end + 1);
            data.truncate(complete);
        }
        if data.contains(&0) || std::str::from_utf8(&data).is_err() {
            if explicit {
                return Err(ErrorCode::NotText);
            }
            if partial {
                break;
            }
            continue;
        }
        let mut sink = GrepSink {
            scan,
            matcher: &matcher,
            path,
            start,
            index: &mut index,
            page: &mut page,
            full: &mut full,
        };
        searcher
            .search_reader(&matcher, CheckedReader { scan, bytes: &data }, &mut sink)
            .map_err(|_| ErrorCode::Io)?;
        if full || partial {
            break;
        }
    }
    if full && page.rows.is_empty() {
        return Err(ErrorCode::OutputLimit);
    }
    scan.check()?;
    let next = full.then(|| cursor(&key, index));
    Ok(ToolResult::Grep {
        truncated: full || scan_limited || page.rows.iter().any(|row| row.truncated),
        matches: page.rows,
        cursor: next,
        scan_limited,
    })
}

struct CheckedReader<'a> {
    scan: &'a Scan,
    bytes: &'a [u8],
}

impl io::Read for CheckedReader<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.scan.check().map_err(|_| io::ErrorKind::TimedOut)?;
        self.bytes.read(buf)
    }
}

struct GrepSink<'a> {
    scan: &'a Scan,
    matcher: &'a RegexMatcher,
    path: &'a str,
    start: u64,
    index: &'a mut u64,
    page: &'a mut Page<GrepMatch>,
    full: &'a mut bool,
}

impl Sink for GrepSink<'_> {
    type Error = io::Error;

    fn matched(&mut self, _: &Searcher, line: &SinkMatch<'_>) -> io::Result<bool> {
        let number = line.line_number().ok_or(io::ErrorKind::InvalidData)?;
        let raw = std::str::from_utf8(line.bytes()).map_err(|_| io::ErrorKind::InvalidData)?;
        let (text, _) = line_parts(raw);
        let result = self.matcher.try_find_iter(text.as_bytes(), |matched| {
            self.scan.check().map_err(|_| io::ErrorKind::TimedOut)?;
            if *self.index >= self.start {
                let budget = if self.page.rows.is_empty() {
                    self.page.remaining
                } else {
                    usize::MAX
                };
                let mut row = GrepMatch {
                    path: self.path.to_owned(),
                    line: number,
                    column: matched.start() + 1,
                    text: String::new(),
                    truncated: false,
                };
                let (text, truncated) = snippet(
                    text,
                    matched.start(),
                    budget.saturating_sub(encoded_bytes(&row) - 1),
                );
                row.text.push_str(text);
                row.truncated = truncated;
                if !self.page.push(row) {
                    *self.full = true;
                    return Ok::<_, io::Error>(false);
                }
            }
            *self.index += 1;
            Ok(true)
        });
        let result = result.map_err(|_| io::ErrorKind::InvalidData)?;
        result?;
        Ok(!*self.full)
    }
}

fn snippet(text: &str, column: usize, budget: usize) -> (&str, bool) {
    let lead = GREP_PREVIEW_BYTES.min(budget / 6) / 2;
    let start = text.floor_char_boundary(column.saturating_sub(lead));
    let (snippet, truncated) = text_preview(&text[start..], GREP_PREVIEW_BYTES, budget);
    (snippet, start != 0 || truncated)
}

fn compile_glob(pattern: &str) -> Result<GlobMatcher> {
    if pattern.len() > PATTERN_BYTES
        || pattern.is_empty()
        || pattern.starts_with('/')
        || pattern.as_bytes().contains(&0)
        || pattern.split('/').any(|part| part == "..")
    {
        return Err(ErrorCode::InvalidPattern);
    }
    GlobBuilder::new(pattern.trim_start_matches("./"))
        .literal_separator(true)
        .build()
        .map(|glob| glob.compile_matcher())
        .map_err(|_| ErrorCode::InvalidPattern)
}

struct Rules {
    parent: Option<Rc<Self>>,
    git: Gitignore,
    local: Gitignore,
}

impl Rules {
    fn load(
        scan: &Scan,
        root: &files::Root,
        dir: &Path,
        parent: Option<Rc<Self>>,
    ) -> Result<Rc<Self>> {
        let mut git = GitignoreBuilder::new(dir);
        let mut local = GitignoreBuilder::new(dir);
        if dir == Path::new(".") {
            add_rules(scan, root, &dir.join(".git/info/exclude"), &mut git)?;
        }
        add_rules(scan, root, &dir.join(".gitignore"), &mut git)?;
        add_rules(scan, root, &dir.join(".ignore"), &mut local)?;
        Ok(Rc::new(Self {
            parent,
            git: git.build().map_err(|_| ErrorCode::ScanLimit)?,
            local: local.build().map_err(|_| ErrorCode::ScanLimit)?,
        }))
    }

    fn ignores(&self, path: &Path, directory: bool) -> bool {
        [true, false]
            .into_iter()
            .find_map(|local| {
                let mut rules = Some(self);
                while let Some(current) = rules {
                    let matcher = if local { &current.local } else { &current.git };
                    match matcher.matched(path, directory) {
                        Match::Ignore(_) => return Some(true),
                        Match::Whitelist(_) => return Some(false),
                        Match::None => rules = current.parent.as_deref(),
                    }
                }
                None
            })
            .unwrap_or(false)
    }
}

fn add_rules(
    scan: &Scan,
    root: &files::Root,
    path: &Path,
    rules: &mut GitignoreBuilder,
) -> Result<()> {
    let mut file = match root.file(path) {
        Ok(file) => file,
        Err(ErrorCode::NotFound | ErrorCode::InvalidPath | ErrorCode::UnsupportedFile) => {
            return Ok(());
        }
        Err(error) => return Err(error),
    };
    let data = files::bytes(scan, &mut file, IGNORE_FILE_BYTES)?;
    if let Ok(text) = std::str::from_utf8(&data) {
        for line in text.trim_start_matches('\u{feff}').lines() {
            scan.check()?;
            let _ = rules.add_line(None, line);
        }
    }
    Ok(())
}

fn candidates(
    scan: &Scan,
    root: &files::Root,
    scope: &Path,
    pattern: &GlobMatcher,
    basename: bool,
) -> Result<(Vec<String>, bool)> {
    let matches = |path: &Path| {
        let candidate = if basename {
            path.file_name().map_or(path, Path::new)
        } else {
            path
        };
        pattern.is_match(candidate)
    };
    match root.directory(scope) {
        Ok(_) => {}
        Err(ErrorCode::UnsupportedFile) => {
            root.check_file(scope)?;
            let paths = scope.to_str().filter(|_| matches(scope)).map(str::to_owned);
            return Ok((paths.into_iter().collect(), false));
        }
        Err(error) => return Err(error),
    }
    let mut inherited = None;
    for dir in scope
        .ancestors()
        .skip(1)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
    {
        let dir = if dir.as_os_str().is_empty() {
            Path::new(".")
        } else {
            dir
        };
        inherited = Some(Rules::load(scan, root, dir, inherited)?);
    }
    let mut stack = vec![(scope.to_owned(), inherited)];
    let mut paths = Vec::new();
    let mut remaining = SCAN_PATHS;
    while let Some((directory, inherited)) = stack.pop() {
        scan.check()?;
        let fd = match root.directory(&directory) {
            Ok(fd) => fd,
            Err(ErrorCode::NotFound | ErrorCode::InvalidPath | ErrorCode::UnsupportedFile) => {
                continue;
            }
            Err(error) => return Err(error),
        };
        let rules = Rules::load(scan, root, &directory, inherited)?;
        let mut dirs = Vec::new();
        if walk_directory(scan, &directory, &fd, &mut remaining, |path, directory| {
            if rules.ignores(Path::new(&path), directory) {
                return;
            }
            if directory {
                dirs.push(path);
            } else if matches(Path::new(&path)) {
                paths.push(path);
            }
        })? {
            paths.sort_unstable();
            return Ok((paths, true));
        }
        dirs.sort_unstable();
        stack.extend(
            dirs.into_iter()
                .rev()
                .map(|path| (PathBuf::from(path), Some(Rc::clone(&rules)))),
        );
    }
    paths.sort_unstable();
    Ok((paths, false))
}

fn walk_directory(
    scan: &Scan,
    directory: &Path,
    fd: &rustix::fd::OwnedFd,
    remaining: &mut usize,
    mut visit: impl FnMut(String, bool),
) -> Result<bool> {
    for entry in Dir::read_from(fd).map_err(files::path_error)? {
        scan.check()?;
        let entry = entry.map_err(files::path_error)?;
        let name = entry.file_name().to_bytes();
        if matches!(name, b"." | b"..") {
            continue;
        }
        if *remaining == 0 {
            return Ok(true);
        }
        *remaining -= 1;
        if name.starts_with(b".") {
            continue;
        }
        let Ok(name) = std::str::from_utf8(name) else {
            continue;
        };
        let kind = match entry.file_type() {
            FileType::Unknown => match statat(fd, entry.file_name(), AtFlags::SYMLINK_NOFOLLOW) {
                Ok(stat) => FileType::from_raw_mode(stat.st_mode),
                Err(rustix::io::Errno::NOENT) => continue,
                Err(error) => return Err(files::path_error(error)),
            },
            kind => kind,
        };
        if !matches!(kind, FileType::Directory | FileType::RegularFile) {
            continue;
        }
        let path = if directory == Path::new(".") {
            name.to_owned()
        } else {
            directory
                .join(name)
                .into_os_string()
                .into_string()
                .map_err(|_| ErrorCode::InvalidPath)?
        };
        if path.len() <= PATH_BYTES {
            visit(path, kind == FileType::Directory);
        }
    }
    Ok(false)
}
