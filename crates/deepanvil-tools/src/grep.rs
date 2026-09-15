use std::collections::BTreeSet;
use std::ffi::OsString;
use std::fs::File;
use std::io::{self, BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
    mpsc,
};
use std::time::{Duration, Instant};

use memchr::memchr;
use deepanvil_core::tool_types::{ToolRequest, ToolResult, ToolResultKind};
use deepanvil_platform::fs::{DirectoryEntryKind, VerifiedDirectory};
use rayon::prelude::*;
use regex::bytes::Regex;
use regex_syntax::hir::{Hir, HirKind};
use serde::Deserialize;

use crate::ResolvedWorkspacePath;
use crate::spill::ReadTarget;
use crate::workspace_ignore::{
    IgnoreDirectory, IgnoreReads, WorkspaceIgnores, global_excludes_path,
};
use crate::workspace_read::{is_resource_failure, open_directory, open_file_in};

const DEFAULT_GREP_HEAD_LIMIT: usize = 250;
const MAX_GREP_HEAD_LIMIT: usize = 1_000;
const MIN_GREP_LINE_BYTES: usize = 8 * 1024;
const MAX_GREP_DISPLAY_BYTES: usize = 1024 * 1024;
const MAX_GREP_LINE_BYTES: usize = 16 * 1024 * 1024;
// Space for the longest continuation notice, including its numeric fields.
const MAX_GREP_CONTINUATION_BYTES: usize = 160;
const GREP_TIMEOUT: Duration = Duration::from_secs(120);
const GREP_CANCELLED: &str = "grep was cancelled";
static GREP_POOL: GrepPool = GrepPool {
    threads: Mutex::new(None),
    busy: AtomicBool::new(false),
};

#[derive(Default, Deserialize)]
struct GrepArgs {
    pattern: Option<String>,
    path: Option<String>,
    head_limit: Option<usize>,
    offset: Option<usize>,
}

pub fn execute(request: &ToolRequest, cwd: &Path, max_bytes: usize) -> ToolResult {
    execute_or_cancel(request, cwd, max_bytes, || false)
}

/// Like [`execute`], but stops the search once `should_cancel` says so.
pub fn execute_or_cancel(
    request: &ToolRequest,
    cwd: &Path,
    max_bytes: usize,
    should_cancel: impl Fn() -> bool,
) -> ToolResult {
    execute_in_session(request, cwd, max_bytes, None, should_cancel)
}

pub(crate) fn execute_in_session(
    request: &ToolRequest,
    cwd: &Path,
    max_bytes: usize,
    spill_dir: Option<&Path>,
    should_cancel: impl Fn() -> bool,
) -> ToolResult {
    execute_search(
        request,
        cwd,
        max_bytes,
        spill_dir,
        &should_cancel,
        GREP_TIMEOUT,
        global_excludes_path,
    )
}

fn execute_search(
    request: &ToolRequest,
    cwd: &Path,
    max_bytes: usize,
    spill_dir: Option<&Path>,
    should_cancel: &dyn Fn() -> bool,
    timeout: Duration,
    global_excludes: impl FnOnce(&Path, &IgnoreReads<'_>) -> Option<PathBuf> + Send + 'static,
) -> ToolResult {
    let started = Instant::now();
    if should_cancel() {
        return ToolResult::cancelled(request, GREP_CANCELLED, None);
    }
    let worker_request = request.clone();
    let cwd = cwd.to_path_buf();
    let spill_dir = spill_dir.map(Path::to_path_buf);
    let stop = Arc::new(AtomicBool::new(false));
    let worker_stop = Arc::clone(&stop);
    let (send, receive) = mpsc::sync_channel(1);
    // A stalled read can keep this worker alive until the read returns.
    if let Err(error) = std::thread::Builder::new().spawn(move || {
        let stop = || worker_stop.load(Ordering::Relaxed);
        let result = search(
            &worker_request,
            &cwd,
            max_bytes,
            spill_dir.as_deref(),
            &stop,
            global_excludes,
        );
        let _ = send.send(result);
    }) {
        return ToolResult::failed(request, format!("cannot start grep worker: {error}"), None);
    }
    // Only the caller invokes its cancellation callback. Check it and the
    // deadline even if the worker has just sent a result.
    let mut outcome = None;
    loop {
        if should_cancel() {
            stop.store(true, Ordering::Relaxed);
            return ToolResult::cancelled(request, GREP_CANCELLED, None);
        }
        let remaining = timeout.saturating_sub(started.elapsed());
        if remaining.is_zero() {
            stop.store(true, Ordering::Relaxed);
            return ToolResult::failed(request, "grep timed out after 120s", None);
        }
        if let Some(outcome) = outcome {
            return outcome;
        }
        match receive.recv_timeout(remaining.min(Duration::from_millis(5))) {
            Ok(result) => outcome = Some(result),
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                outcome = Some(ToolResult::failed(request, "grep worker stopped", None));
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {}
        }
    }
}

fn search(
    request: &ToolRequest,
    cwd: &Path,
    max_bytes: usize,
    spill_dir: Option<&Path>,
    stop: &(impl Fn() -> bool + Sync),
    global_excludes: impl FnOnce(&Path, &IgnoreReads<'_>) -> Option<PathBuf>,
) -> ToolResult {
    let args = parse_args(request);
    let pattern = args.pattern.as_deref().or(request
        .target
        .as_deref()
        .filter(|target| !target.is_empty()));
    let Some(pattern) = pattern else {
        return ToolResult::failed(request, "grep pattern is required", None);
    };
    let regex = match compile_pattern(pattern) {
        Ok(regex) => regex,
        Err(error) => return ToolResult::failed(request, error, None),
    };
    let requested = args.path.as_deref().unwrap_or(".");
    let target = match crate::spill::resolve_read_path(cwd, Some(requested), spill_dir) {
        Ok(target) => target,
        Err(error) => return ToolResult::failed(request, error, None),
    };
    if let ReadTarget::Workspace(workspace) = &target
        && [&workspace.path, &workspace.canonical]
            .into_iter()
            .any(|path| {
                path.strip_prefix(&workspace.root)
                    .is_ok_and(|relative| relative.iter().any(is_git_directory))
            })
    {
        return render_search(request, GrepPageCollector::new(0, 0, 0), max_bytes);
    }
    let mut page = GrepPageCollector::new(
        args.offset.unwrap_or(0),
        normalized_head_limit(args.head_limit),
        max_bytes.max(1),
    );
    let max_line_bytes = max_bytes.clamp(MIN_GREP_LINE_BYTES, MAX_GREP_DISPLAY_BYTES);
    let result = match target {
        ReadTarget::Spill(_, file) => {
            search_file(file, None, &regex, max_line_bytes, &mut page, stop, true)
        }
        ReadTarget::Workspace(workspace) => {
            let label = if Path::new(requested).is_absolute() {
                workspace.path.as_path()
            } else {
                workspace.path.strip_prefix(cwd).unwrap_or(&workspace.path)
            };
            let search = || match open_directory(&workspace.root, &workspace.canonical) {
                Ok(directory) if !stop() => {
                    let reads = IgnoreReads::new(stop);
                    let global = global_excludes(cwd, &reads);
                    let ignores = WorkspaceIgnores::new(
                        &workspace.root,
                        &workspace.canonical,
                        global.as_deref(),
                        &reads,
                    );
                    DirectorySearch {
                        workspace: &workspace,
                        label,
                        regex: &regex,
                        max_line_bytes,
                        ignores: &ignores,
                    }
                    .search(&directory, &mut page, &reads, stop, &GREP_POOL)
                }
                Ok(_) => Ok(()),
                Err(directory_error) if is_resource_failure(&directory_error) => {
                    Err(directory_error)
                }
                Err(directory_error) => match open_explicit_file(&workspace) {
                    Ok(file) => search_file(
                        file,
                        Some(label),
                        &regex,
                        max_line_bytes,
                        &mut page,
                        stop,
                        true,
                    ),
                    Err(error)
                        if error.kind() == io::ErrorKind::NotFound
                            && directory_error.kind() == io::ErrorKind::NotFound =>
                    {
                        Ok(())
                    }
                    Err(error) => Err(io::Error::new(
                        error.kind(),
                        format!("cannot read {}: {error}", label.display()),
                    )),
                },
            };
            search().and_then(|()| crate::workspace_read::open_root(&workspace.root).map(drop))
        }
    };
    if let Err(error) = result {
        return ToolResult::failed(request, error.to_string(), None);
    }
    render_search(request, page, max_bytes)
}

fn open_explicit_file(workspace: &ResolvedWorkspacePath) -> io::Result<File> {
    let path = &workspace.canonical;
    let (parent, name) = path
        .parent()
        .zip(path.file_name())
        .ok_or(io::ErrorKind::InvalidInput)?;
    let directory = open_directory(&workspace.root, parent)?;
    open_file_in(&directory, name)
}

fn compile_pattern(pattern: &str) -> Result<Regex, String> {
    if !pattern.contains(['\\', '\n', '\0']) {
        return Regex::new(pattern).map_err(|error| error.to_string());
    }
    let hir = regex_syntax::ParserBuilder::new()
        .utf8(false)
        .build()
        .parse(pattern)
        .map_err(|error| error.to_string())?;
    if contains_literal(&hir, b'\n') {
        return Err(format!(
            "the pattern can match a line break, which grep does not support: {pattern}"
        ));
    }
    if contains_literal(&hir, 0) {
        return Err("pattern contains a NUL byte but it is impossible to match".to_string());
    }
    Regex::new(pattern).map_err(|error| error.to_string())
}

// Classes such as whitespace also match ordinary line content. As in ripgrep,
// the line-break error is reserved for literal terminators in the compiled pattern.
fn contains_literal(hir: &Hir, byte: u8) -> bool {
    match hir.kind() {
        HirKind::Literal(literal) => literal.0.contains(&byte),
        kind => kind
            .subs()
            .iter()
            .any(|child| contains_literal(child, byte)),
    }
}

fn is_git_directory(name: &std::ffi::OsStr) -> bool {
    if cfg!(windows) {
        name.as_encoded_bytes().eq_ignore_ascii_case(b".git")
    } else {
        name == ".git"
    }
}

struct DirectorySearch<'a> {
    workspace: &'a ResolvedWorkspacePath,
    label: &'a Path,
    regex: &'a Regex,
    max_line_bytes: usize,
    ignores: &'a WorkspaceIgnores<'a>,
}

struct GrepPool {
    threads: Mutex<Option<Arc<rayon::ThreadPool>>>,
    busy: AtomicBool,
}

impl GrepPool {
    fn try_admit(&self) -> Option<PoolAdmission<'_>> {
        self.busy
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .ok()?;
        Some(PoolAdmission(&self.busy))
    }
}

struct PoolAdmission<'a>(&'a AtomicBool);

impl Drop for PoolAdmission<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

fn grep_pool(
    pool: &Mutex<Option<Arc<rayon::ThreadPool>>>,
    start: impl FnOnce() -> Result<rayon::ThreadPool, rayon::ThreadPoolBuildError>,
) -> Option<Arc<rayon::ThreadPool>> {
    let mut pool = pool.lock().ok()?;
    if pool.is_none() {
        *pool = start().ok().map(Arc::new);
    }
    pool.clone()
}

impl DirectorySearch<'_> {
    fn search(
        &self,
        directory: &VerifiedDirectory,
        page: &mut GrepPageCollector,
        reads: &IgnoreReads<'_>,
        should_stop: &(impl Fn() -> bool + Sync),
        pool: &GrepPool,
    ) -> io::Result<()> {
        reads.check()?;
        // Keep only paths during discovery. Ordering happens as each entry is
        // inserted, so cancellation can interrupt it even in a flat directory.
        let mut files = BTreeSet::new();
        let result = self.walk(directory, Path::new(""), None, &mut files, reads);
        if should_stop() {
            return Ok(());
        }
        result?;
        let files = files.into_iter().map(PathBuf::from);
        if page.offset == 0
            && let Some(admission) = pool.try_admit()
        {
            let pool = grep_pool(&pool.threads, || {
                let threads = std::thread::available_parallelism()
                    .map_or(2, usize::from)
                    .min(8);
                rayon::ThreadPoolBuilder::new().num_threads(threads).build()
            });
            if let Some(pool) = pool {
                return pool.install(move || {
                    // Keep admission while reads are outstanding, even after the caller times out.
                    let _admission = admission;
                    self.search_directory(directory, files, page, should_stop, true)
                });
            }
        }
        self.search_directory(directory, files, page, should_stop, false)
    }

    fn search_directory(
        &self,
        directory: &VerifiedDirectory,
        mut files: impl Iterator<Item = PathBuf>,
        page: &mut GrepPageCollector,
        should_stop: &(impl Fn() -> bool + Sync),
        parallel: bool,
    ) -> io::Result<()> {
        while !should_stop() && (page.offset != 0 || !page.has_next_page()) {
            let batch = files.by_ref().take(128).collect::<Vec<_>>();
            if batch.is_empty() {
                break;
            }
            if !parallel {
                self.search_files(directory, &batch, self.regex, page, should_stop)?;
                continue;
            }
            let chunks = batch
                .par_chunks(16)
                .map(|chunk| {
                    let mut first = GrepPageCollector::new(0, page.limit, page.retained_budget);
                    self.search_files(
                        directory,
                        chunk,
                        &self.regex.clone(),
                        &mut first,
                        should_stop,
                    )?;
                    Ok(first)
                })
                .collect::<Vec<io::Result<_>>>();
            for chunk in chunks {
                page.append_first_page(chunk?);
            }
        }
        Ok(())
    }

    fn walk(
        &self,
        base: &VerifiedDirectory,
        relative: &Path,
        parents: Option<&IgnoreDirectory<'_>>,
        files: &mut BTreeSet<OsString>,
        reads: &IgnoreReads<'_>,
    ) -> io::Result<()> {
        let should_stop = reads.stop;
        if should_stop() {
            return Ok(());
        }
        let opened = open_search_directory(base, relative)?;
        if !relative.as_os_str().is_empty() && opened.is_none() {
            return Ok(());
        }
        let directory = opened.as_ref().unwrap_or(base);
        let path = self.workspace.canonical.join(relative);
        let ignores = IgnoreDirectory {
            rules: self.ignores.directory(&path, directory, reads),
            parent: parents,
        };
        reads.check()?;
        let mut folders = Vec::new();
        let entries = directory.visit_entries(|entry| {
            if should_stop() {
                return Err(io::ErrorKind::Interrupted.into());
            }
            if is_git_directory(&entry.name) || entry.kind == DirectoryEntryKind::Other {
                return Ok(());
            }
            let is_dir = entry.kind == DirectoryEntryKind::Directory;
            if self
                .ignores
                .entry_ignored(&path.join(&entry.name), is_dir, entry.hidden, &ignores)
            {
                return Ok(());
            }
            let child = relative.join(entry.name);
            if is_dir {
                folders.push(child);
            } else {
                files.insert(child.into_os_string());
            }
            Ok(())
        });
        if let Err(error) = entries {
            if should_stop() {
                return Ok(());
            }
            return Err(error);
        }
        drop(opened);
        for child in folders {
            self.walk(base, &child, Some(&ignores), files, reads)?;
        }
        Ok(())
    }

    fn search_files(
        &self,
        base: &VerifiedDirectory,
        files: &[PathBuf],
        regex: &Regex,
        page: &mut GrepPageCollector,
        should_stop: &dyn Fn() -> bool,
    ) -> io::Result<()> {
        let mut parent = None;
        let mut opened = None;
        for path in files {
            if should_stop() || (page.offset == 0 && page.has_next_page()) {
                break;
            }
            let current = path.parent().expect("relative file path");
            if parent != Some(current) {
                parent = Some(current);
                opened = open_search_directory(base, current)?;
            }
            let directory = if current.as_os_str().is_empty() {
                Some(base)
            } else {
                opened.as_ref()
            };
            if let Some(directory) = directory {
                let found = open_file_in(directory, path.file_name().expect("file name")).and_then(
                    |file| {
                        let label = self.label.join(path);
                        search_file(
                            file,
                            Some(&label),
                            regex,
                            self.max_line_bytes,
                            page,
                            should_stop,
                            false,
                        )
                    },
                );
                if let Err(error) = found
                    && is_resource_failure(&error)
                {
                    return Err(error);
                }
            }
        }
        Ok(())
    }
}

fn open_search_directory(
    base: &VerifiedDirectory,
    relative: &Path,
) -> io::Result<Option<VerifiedDirectory>> {
    let mut directory = None;
    for component in relative {
        match directory.as_ref().unwrap_or(base).child_for_read(component) {
            Ok(child) => directory = Some(child),
            Err(error) if is_resource_failure(&error) => return Err(error),
            Err(_) => return Ok(None),
        }
    }
    Ok(directory)
}

fn search_file(
    file: File,
    path: Option<&Path>,
    regex: &Regex,
    max_line_bytes: usize,
    page: &mut GrepPageCollector,
    should_stop: &dyn Fn() -> bool,
    explicit: bool,
) -> io::Result<()> {
    let saved = (
        page.total_lines,
        page.lines.len(),
        page.retained_bytes,
        page.skipped_lines,
    );
    let mut reader = BufReader::with_capacity(32 * 1024, file);
    let prefix = reader.fill_buf()?;
    let encoding = if prefix.starts_with(b"\xef\xbb\xbf") {
        reader.consume(3);
        None
    } else if prefix.starts_with(b"\xff\xfe") {
        reader.consume(2);
        Some(false)
    } else if prefix.starts_with(b"\xfe\xff") {
        reader.consume(2);
        Some(true)
    } else {
        None
    };
    let path = path.map(Path::to_string_lossy);
    #[cfg(windows)]
    let path = path.map(|path| path.replace('\\', "/"));
    let mut visit = |number, line: &[u8], length| {
        if length > MAX_GREP_LINE_BYTES {
            page.skipped_lines += 1;
        } else if regex.is_match(line) {
            page.push(path.as_deref(), number, line, length, max_line_bytes);
        }
    };
    let read = match encoding {
        Some(big_endian) => scan_utf16(reader, big_endian, should_stop, explicit, &mut visit),
        None => scan_bytes(reader, should_stop, explicit, &mut visit),
    };
    let binary_match =
        explicit && matches!(read, Ok(ScanEnd::Binary)) && page.total_lines > saved.0;
    if !matches!(read, Ok(ScanEnd::Text)) {
        (page.total_lines, _, page.retained_bytes, page.skipped_lines) = saved;
        page.lines.truncate(saved.1);
    }
    if binary_match {
        let text = path.map_or_else(
            || "binary file matches".to_string(),
            |path| format!("{path}: binary file matches"),
        );
        page.total_lines += 1;
        if saved.0 >= page.offset && saved.0 - page.offset < page.limit {
            page.retain(StoredLine {
                text,
                truncated: false,
            });
        }
    }
    read.map(drop)
}

enum ScanEnd {
    Text,
    Binary,
    Stopped,
}

fn scan_bytes(
    mut reader: impl BufRead,
    should_stop: &dyn Fn() -> bool,
    explicit: bool,
    visit: &mut impl FnMut(usize, &[u8], usize),
) -> io::Result<ScanEnd> {
    let mut line = SearchLine::default();
    let mut binary = false;
    while !should_stop() {
        let data = reader.fill_buf()?;
        if data.is_empty() {
            if line.length != 0 {
                line.finish(b"", false, visit);
            }
            return Ok(if binary {
                ScanEnd::Binary
            } else {
                ScanEnd::Text
            });
        }
        binary |= memchr(0, data).is_some();
        if binary && !explicit {
            return Ok(ScanEnd::Binary);
        }
        let mut start = 0;
        let breaks = if binary {
            memchr::memchr2_iter(b'\n', 0, data)
        } else {
            memchr::memchr2_iter(b'\n', b'\n', data)
        };
        for end in breaks {
            line.finish(&data[start..end], true, visit);
            start = end + 1;
        }
        line.extend(&data[start..]);
        let consumed = data.len();
        reader.consume(consumed);
    }
    Ok(ScanEnd::Stopped)
}

fn scan_utf16(
    mut reader: impl BufRead,
    big_endian: bool,
    should_stop: &dyn Fn() -> bool,
    explicit: bool,
    visit: &mut impl FnMut(usize, &[u8], usize),
) -> io::Result<ScanEnd> {
    let mut line = SearchLine::default();
    let mut binary = false;
    let mut error = None;
    let units = std::iter::from_fn(|| {
        let mut unit = [0; 2];
        match reader.read(&mut unit[..1]) {
            Ok(0) => return None,
            Ok(_) => match reader.read_exact(&mut unit[1..]) {
                Ok(()) => {}
                Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => return Some(0xfffd),
                Err(err) => {
                    error = Some(err);
                    return None;
                }
            },
            Err(err) => {
                error = Some(err);
                return None;
            }
        }
        Some(if big_endian {
            u16::from_be_bytes(unit)
        } else {
            u16::from_le_bytes(unit)
        })
    });
    for (index, scalar) in char::decode_utf16(units).enumerate() {
        if index % 1024 == 0 && should_stop() {
            return Ok(ScanEnd::Stopped);
        }
        match scalar.unwrap_or(char::REPLACEMENT_CHARACTER) {
            '\0' if !explicit => return Ok(ScanEnd::Binary),
            '\0' => {
                binary = true;
                line.finish(b"", true, visit);
            }
            '\n' => line.finish(b"", true, visit),
            ch => line.extend(ch.encode_utf8(&mut [0; 4]).as_bytes()),
        }
    }
    if let Some(error) = error {
        return Err(error);
    }
    if line.length != 0 {
        line.finish(b"", false, visit);
    }
    Ok(if binary {
        ScanEnd::Binary
    } else {
        ScanEnd::Text
    })
}

#[derive(Default)]
struct SearchLine {
    number: usize,
    length: usize,
    bytes: Vec<u8>,
    last: Option<u8>,
}

impl SearchLine {
    fn extend(&mut self, bytes: &[u8]) {
        // Leave room for the CR in a max-sized CRLF line.
        let keep = bytes
            .len()
            .min((MAX_GREP_LINE_BYTES + 1).saturating_sub(self.bytes.len()));
        self.bytes.extend_from_slice(&bytes[..keep]);
        self.length = self.length.saturating_add(bytes.len());
        self.last = bytes.last().copied().or(self.last);
    }

    fn finish(&mut self, tail: &[u8], newline: bool, visit: &mut impl FnMut(usize, &[u8], usize)) {
        self.number += 1;
        if self.length == 0 {
            let text = if newline {
                tail.strip_suffix(b"\r").unwrap_or(tail)
            } else {
                tail
            };
            visit(self.number, text, text.len());
        } else {
            self.extend(tail);
            if newline && self.last == Some(b'\r') {
                if self.length == self.bytes.len() {
                    self.bytes.pop();
                }
                self.length -= 1;
            }
            visit(self.number, &self.bytes, self.length);
            self.bytes.clear();
            self.length = 0;
            self.last = None;
        }
    }
}

fn render_search(
    request: &ToolRequest,
    collector: GrepPageCollector,
    max_bytes: usize,
) -> ToolResult {
    let no_matches = collector.total_lines == 0;
    let skipped_lines = collector.skipped_lines;
    let (mut output, truncated) = if no_matches {
        ("(no matches)".to_string(), false)
    } else {
        match collector.render(max_bytes) {
            Ok(page) => page,
            Err(error) => return ToolResult::failed(request, error, None),
        }
    };
    if skipped_lines > 0 {
        output.push_str(&format!(
            "\n{skipped_lines} lines longer than 16 MiB were not searched"
        ));
    }
    ToolResult::completed_kind(
        request,
        output,
        truncated || skipped_lines > 0,
        if no_matches {
            ToolResultKind::NoMatches
        } else if truncated || skipped_lines > 0 {
            ToolResultKind::Truncated
        } else {
            ToolResultKind::Success
        },
    )
}

fn parse_args(request: &ToolRequest) -> GrepArgs {
    request
        .raw_arguments
        .as_deref()
        .and_then(|raw| serde_json::from_str::<GrepArgs>(raw).ok())
        .unwrap_or_default()
}

fn normalized_head_limit(head_limit: Option<usize>) -> usize {
    match head_limit {
        None | Some(0) => DEFAULT_GREP_HEAD_LIMIT,
        Some(limit) => limit.min(MAX_GREP_HEAD_LIMIT),
    }
}

struct GrepPageCollector {
    offset: usize,
    limit: usize,
    total_lines: usize,
    retained_bytes: usize,
    retained_budget: usize,
    lines: Vec<StoredLine>,
    skipped_lines: usize,
}

struct StoredLine {
    text: String,
    truncated: bool,
}

impl GrepPageCollector {
    fn new(offset: usize, limit: usize, retained_budget: usize) -> Self {
        Self {
            offset,
            limit,
            total_lines: 0,
            retained_bytes: 0,
            retained_budget,
            lines: Vec::new(),
            skipped_lines: 0,
        }
    }

    fn has_next_page(&self) -> bool {
        self.total_lines.saturating_sub(self.offset) > self.limit
    }

    fn push(
        &mut self,
        path: Option<&str>,
        number: usize,
        line: &[u8],
        length: usize,
        max_line_bytes: usize,
    ) {
        let index = self.total_lines;
        self.total_lines = self.total_lines.saturating_add(1);
        if index < self.offset || index - self.offset >= self.limit {
            return;
        }
        let prefix = match path {
            Some(path) => format!("{path}:{number}:"),
            None => format!("{number}:"),
        };
        let mut keep = line.len().min(max_line_bytes);
        if length > keep {
            let notice_bytes =
                crate::process::preserve_ingress_omission_notice(String::new(), length).len();
            let preview_budget = self
                .retained_budget
                .saturating_sub(prefix.len() + notice_bytes + MAX_GREP_CONTINUATION_BYTES);
            if preview_budget > 0 {
                keep = keep.min(preview_budget);
            }
        }
        while keep < line.len() && keep > 0 && line[keep] & 0xc0 == 0x80 {
            keep -= 1;
        }
        let omitted = length.saturating_sub(keep);
        let line = String::from_utf8_lossy(&line[..keep]);
        let mut text = prefix;
        text.push_str(&line);
        let text = crate::process::preserve_ingress_omission_notice(text, omitted);
        self.retain(StoredLine {
            text,
            truncated: omitted > 0,
        });
    }

    // Retain original records through the first one that exceeds the page budget.
    // A worker's budget starts at zero, so the final page can only need fewer.
    fn retain(&mut self, line: StoredLine) {
        let separator = usize::from(!self.lines.is_empty());
        if self.retained_bytes.saturating_add(separator) >= self.retained_budget {
            return;
        }
        self.retained_bytes += separator + line.text.len();
        self.lines.push(line);
    }

    fn append_first_page(&mut self, page: Self) {
        debug_assert_eq!(self.offset, 0);
        let selected = self
            .limit
            .saturating_sub(self.total_lines)
            .min(page.total_lines);
        self.total_lines = self.total_lines.saturating_add(page.total_lines);
        self.skipped_lines += page.skipped_lines;
        for line in page.lines.into_iter().take(selected) {
            self.retain(line);
        }
    }
    fn render(mut self, max_bytes: usize) -> Result<(String, bool), &'static str> {
        let remaining = self.total_lines.saturating_sub(self.offset);
        if remaining == 0 {
            return Ok((String::new(), false));
        }
        let notice = loop {
            let shown = self.lines.len();
            if shown == 0 {
                return Err("grep output budget is too small to show a result");
            }
            let notice = (shown < remaining).then(|| {
                let next_offset = self.offset + shown;
                if self.offset == 0 {
                    format!("[Showing first {shown} results; use offset={next_offset} to continue]")
                } else {
                    format!(
                        "[Showing results {}-{next_offset} of {}; use offset={next_offset} to continue]",
                        self.offset + 1,
                        self.total_lines,
                    )
                }
            });
            let notice_bytes = notice.as_ref().map_or(0, |text| text.len() + 1);
            if self.retained_bytes.saturating_add(notice_bytes) <= max_bytes {
                break notice;
            }
            let removed = self.lines.pop().expect("there is a record to remove");
            self.retained_bytes -= removed.text.len() + usize::from(!self.lines.is_empty());
        };
        let truncated = self.lines.len() < remaining.min(self.limit)
            || self.lines.iter().any(|line| line.truncated);
        let mut output = String::with_capacity(self.retained_bytes);
        for line in self.lines {
            if !output.is_empty() {
                output.push('\n');
            }
            output.push_str(&line.text);
        }
        if let Some(notice) = notice {
            output.push('\n');
            output.push_str(&notice);
        }
        Ok((output, truncated))
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::fs;
    use std::time::{SystemTime, UNIX_EPOCH};

    use deepanvil_core::approval_types::ActionKind;
    use deepanvil_core::tool_types::{ToolName, ToolResultKind, ToolStatus};

    use super::*;

    #[test]
    fn grep_retries_starting_the_pool_after_a_failure() {
        let pool = Mutex::new(None);
        let failed = grep_pool(&pool, || {
            rayon::ThreadPoolBuilder::new()
                .num_threads(1)
                .spawn_handler(|_| Err(io::Error::other("could not start a thread")))
                .build()
        });
        assert!(failed.is_none());
        let running = grep_pool(&pool, || {
            rayon::ThreadPoolBuilder::new().num_threads(1).build()
        });
        assert!(running.is_some(), "the next search must retry pool startup");
    }

    #[test]
    fn a_search_after_a_stalled_one_still_completes() {
        let fixture = crate::workspace_tempdir().unwrap();
        let cwd = fixture.path();
        fs::write(cwd.join("notes.txt"), "needle\n").unwrap();
        let pool = GrepPool {
            threads: Mutex::new(Some(Arc::new(
                rayon::ThreadPoolBuilder::new()
                    .num_threads(1)
                    .build()
                    .unwrap(),
            ))),
            busy: AtomicBool::new(false),
        };
        let search = |stop: &(dyn Fn() -> bool + Sync)| {
            let workspace = crate::resolve_workspace_read_path(cwd, None).unwrap();
            let directory = open_directory(&workspace.root, &workspace.canonical).unwrap();
            let reads = IgnoreReads::new(stop);
            let ignores = WorkspaceIgnores::new(&workspace.root, cwd, None, &reads);
            let mut page = GrepPageCollector::new(0, 10, 4096);
            DirectorySearch {
                workspace: &workspace,
                label: Path::new(""),
                regex: &Regex::new("needle").unwrap(),
                max_line_bytes: 4096,
                ignores: &ignores,
            }
            .search(&directory, &mut page, &reads, &stop, &pool)
            .unwrap();
            page.total_lines
        };

        let (started, waiting) = mpsc::channel();
        let (release, blocked) = mpsc::channel::<()>();
        let blocked = Mutex::new(Some(blocked));
        let stop = AtomicBool::new(false);
        std::thread::scope(|scope| {
            let first = scope.spawn(|| {
                search(&|| {
                    if rayon::current_thread_index().is_some()
                        && let Some(blocked) = blocked.lock().unwrap().take()
                    {
                        started.send(()).unwrap();
                        // Hold the worker until the second search returns.
                        let _ = blocked.recv();
                    }
                    stop.load(Ordering::Relaxed)
                })
            });
            let first_started = waiting.recv_timeout(Duration::from_secs(2));
            // The caller sets this flag at the deadline, even if a read is still pending.
            stop.store(true, Ordering::Relaxed);
            let (finished, result) = mpsc::channel();
            scope.spawn(move || {
                let _ = finished.send(search(&|| false));
            });
            let second = result.recv_timeout(Duration::from_secs(2));
            drop(release);

            first_started.expect("the first search entered the pool");
            assert_eq!(second.expect("the second search finished"), 1);
            assert_eq!(first.join().unwrap(), 0);
        });
    }

    #[test]
    fn grep_returns_at_the_deadline_while_the_search_is_still_blocked() {
        let workspace = crate::workspace_tempdir().unwrap();
        let cwd = workspace.path();
        let (entered, waiting) = mpsc::channel();
        let (release, blocked) = mpsc::channel();
        let (finished, result) = mpsc::channel();
        std::thread::scope(|scope| {
            scope.spawn(move || {
                let request = grep_request(r#"{"pattern":"needle"}"#);
                let output = execute_search(
                    &request,
                    cwd,
                    4096,
                    None,
                    &|| false,
                    Duration::from_millis(250),
                    move |_, _| {
                        entered.send(()).unwrap();
                        let _ = blocked.recv();
                        None
                    },
                );
                finished.send(output).unwrap();
            });
            let started = waiting.recv_timeout(Duration::from_secs(2));
            let outcome = result.recv_timeout(Duration::from_secs(2));
            let _ = release.send(());
            started.expect("the search reached the blocking read");
            let output = outcome.expect("grep must return while its read is still blocked");
            assert_eq!(output.error.as_deref(), Some("grep timed out after 120s"));
        });
    }

    #[test]
    fn grep_matches_the_whole_line_without_matching_a_cut() {
        let workspace = crate::workspace_tempdir().unwrap();
        for (pattern, text, matched) in [
            (
                "needle",
                format!("{}needle\n", "x".repeat(1024 * 1024)),
                true,
            ),
            ("x$", format!("{}needle\n", "x".repeat(1024 * 1024)), false),
            (
                "�",
                format!("{}界needle\n", "x".repeat(1024 * 1024 - 1)),
                false,
            ),
        ] {
            fs::write(workspace.path().join("long.txt"), text).unwrap();
            let request = grep_request(&serde_json::json!({"pattern": pattern}).to_string());
            let result = execute(&request, workspace.path(), 4096);
            assert_eq!(
                result.output.as_deref() != Some("(no matches)"),
                matched,
                "{pattern}: {result:?}"
            );
        }
    }

    #[test]
    fn grep_notes_each_line_over_sixteen_mib_once() {
        let workspace = crate::workspace_tempdir().unwrap();
        let oversized = format!("needle{}\n", "x".repeat(16 * 1024 * 1024));
        for name in ["a.txt", "b.txt"] {
            fs::write(workspace.path().join(name), &oversized).unwrap();
        }
        let request = grep_request(r#"{"pattern":"needle"}"#);
        let result = execute(&request, workspace.path(), 4096);
        assert_eq!(
            result.output.as_deref(),
            Some("(no matches)\n2 lines longer than 16 MiB were not searched")
        );
    }

    #[test]
    fn grep_continues_at_the_first_match_cut_by_the_byte_budget() {
        let workspace = crate::workspace_tempdir().unwrap();
        let cwd = workspace.path();
        fs::write(
            cwd.join("notes.txt"),
            "needle 1\nneedle 2\nneedle 3\nneedle 4\n",
        )
        .unwrap();
        let first = execute(
            &grep_request(r#"{"pattern":"needle","path":"notes.txt","head_limit":3}"#),
            cwd,
            80,
        );
        assert_eq!(
            first.output.as_deref(),
            Some("notes.txt:1:needle 1\n[Showing first 1 results; use offset=1 to continue]"),
        );
        let second = execute(
            &grep_request(r#"{"pattern":"needle","path":"notes.txt","offset":1}"#),
            cwd,
            80,
        );
        assert_eq!(
            second.output.as_deref(),
            Some("notes.txt:2:needle 2\nnotes.txt:3:needle 3\nnotes.txt:4:needle 4"),
        );
    }

    #[test]
    fn grep_reports_a_budget_too_small_to_show_a_match() {
        let workspace = crate::workspace_tempdir().unwrap();
        fs::write(workspace.path().join("notes.txt"), "needle\n").unwrap();
        let result = execute(
            &grep_request(r#"{"pattern":"needle"}"#),
            workspace.path(),
            8,
        );
        assert_eq!(
            result.error.as_deref(),
            Some("grep output budget is too small to show a result")
        );
    }

    #[test]
    fn grep_paginates_without_skipping_matches_across_chunk_and_batch_boundaries() {
        for boundary in [16, 128] {
            let workspace = crate::workspace_tempdir().unwrap();
            let first = "needle first";
            let second = format!("needle{}", "b".repeat(120));
            for index in 0..=boundary {
                let content = match index {
                    0 => first,
                    index if index == boundary => second.as_str(),
                    _ => "miss",
                };
                fs::write(workspace.path().join(format!("{index:03}.txt")), content).unwrap();
            }
            let request = grep_request(r#"{"pattern":"needle","head_limit":2}"#);
            let result = execute(&request, workspace.path(), 100);
            assert_eq!(
                result.output.as_deref(),
                Some("000.txt:1:needle first\n[Showing first 1 results; use offset=1 to continue]"),
            );
            let next = grep_request(r#"{"pattern":"needle","offset":1}"#);
            let next_page = execute(&next, workspace.path(), 200);
            assert_eq!(
                next_page.output.as_deref(),
                Some(format!("{boundary:03}.txt:1:{second}").as_str()),
            );
        }
    }

    #[test]
    fn grep_checks_cancellation_during_discovery() {
        let workspace = crate::workspace_tempdir().unwrap();
        let (entered, waiting) = mpsc::channel();
        let result = execute_search(
            &grep_request(r#"{"pattern":"needle"}"#),
            workspace.path(),
            4096,
            None,
            &|| waiting.try_recv().is_ok(),
            Duration::from_secs(2),
            move |_, reads| {
                entered.send(()).unwrap();
                let started = Instant::now();
                while !(reads.stop)() && started.elapsed() < Duration::from_secs(2) {
                    std::thread::sleep(Duration::from_millis(1));
                }
                None
            },
        );
        assert_eq!(result.status, ToolStatus::Cancelled);
    }

    #[test]
    fn grep_skips_an_oversized_ignore_file() {
        let workspace = crate::workspace_tempdir().unwrap();
        let mut rules = String::from("notes.txt\n#");
        rules.push_str(&"x".repeat(1024 * 1024));
        fs::write(workspace.path().join(".ignore"), rules).unwrap();
        fs::write(workspace.path().join("notes.txt"), "needle").unwrap();
        let result = execute(
            &grep_request(r#"{"pattern":"needle"}"#),
            workspace.path(),
            4096,
        );
        assert_eq!(result.output.as_deref(), Some("notes.txt:1:needle"));
    }

    #[cfg(unix)]
    #[test]
    fn grep_searches_deep_trees_with_a_low_descriptor_limit() {
        use std::os::unix::process::CommandExt;
        const CHILD: &str = "DEEPANVIL_TEST_GREP_LOW_DESCRIPTOR_LIMIT";
        if std::env::var_os(CHILD).is_none() {
            let mut child = std::process::Command::new(std::env::current_exe().unwrap());
            child
                .args([
                    "--exact",
                    "grep::tests::grep_searches_deep_trees_with_a_low_descriptor_limit",
                ])
                .env(CHILD, "1");
            unsafe {
                child.pre_exec(|| {
                    let mut limit = libc::rlimit {
                        rlim_cur: 0,
                        rlim_max: 0,
                    };
                    if libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) != 0 {
                        return Err(io::Error::last_os_error());
                    }
                    limit.rlim_cur = 48.min(limit.rlim_max);
                    if libc::setrlimit(libc::RLIMIT_NOFILE, &limit) != 0 {
                        return Err(io::Error::last_os_error());
                    }
                    Ok(())
                });
            }
            let output = child.output().unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stdout)
            );
            return;
        }
        let workspace = crate::workspace_tempdir().unwrap();
        let leaf = workspace.path().join("level/".repeat(64));
        fs::create_dir_all(&leaf).unwrap();
        fs::write(leaf.join("notes.txt"), "needle").unwrap();
        let result = execute(
            &grep_request(r#"{"pattern":"needle"}"#),
            workspace.path(),
            4096,
        );
        assert!(
            result
                .output
                .as_deref()
                .unwrap_or_default()
                .contains("notes.txt:1:needle"),
            "{result:?}"
        );
        let mut descriptors = Vec::new();
        while let Ok(file) = File::open(leaf.join("notes.txt")) {
            descriptors.push(file);
        }
        assert_eq!(
            execute(
                &grep_request(r#"{"pattern":"needle"}"#),
                workspace.path(),
                4096
            )
            .status,
            ToolStatus::Failed
        );
    }

    #[test]
    fn grep_uses_byte_regex_with_unicode_defaults() {
        let workspace = crate::workspace_tempdir().unwrap();
        fs::write(workspace.path().join("notes.txt"), b"needle\xff\n").unwrap();
        for (pattern, expected) in [
            (r"(?-u:\xFF)", "notes.txt:1:needle�"),
            ("�", "(no matches)"),
        ] {
            let request = grep_request(&serde_json::json!({"pattern": pattern}).to_string());
            let result = execute(&request, workspace.path(), 4096);
            assert_eq!(result.output.as_deref(), Some(expected), "{result:?}");
        }
    }

    #[test]
    fn grep_refuses_explicit_line_breaks_in_patterns() {
        let workspace = crate::workspace_tempdir().unwrap();
        for pattern in [r"needle\n", r"\x0a", "needle\n", r"[\n]"] {
            let request = grep_request(&serde_json::json!({"pattern": pattern}).to_string());
            let result = execute(&request, workspace.path(), 4096);
            assert_eq!(
                result.error.as_deref(),
                Some(
                    format!(
                        "the pattern can match a line break, which grep does not support: {pattern}"
                    )
                    .as_str()
                )
            );
        }
    }

    #[test]
    fn grep_admits_whitelisted_hidden_files_and_always_skips_dot_git() {
        let workspace = crate::workspace_tempdir().unwrap();
        let cwd = workspace.path();
        fs::create_dir(cwd.join(".git")).unwrap();
        fs::write(cwd.join(".git/notes.txt"), "needle\n").unwrap();
        fs::write(cwd.join(".env"), "needle\r\n").unwrap();
        fs::write(cwd.join(".hidden"), "needle\n").unwrap();
        fs::write(cwd.join(".ignore"), "!.env\n!.git/\n").unwrap();
        for (target, expected) in [
            (".", ".env:1:needle"),
            (".env", ".env:1:needle"),
            (".git/notes.txt", "(no matches)"),
        ] {
            let request = grep_request(
                &serde_json::json!({"pattern": "^needle$", "path": target}).to_string(),
            );
            assert_eq!(
                execute(&request, cwd, 4096).output.as_deref(),
                Some(expected)
            );
        }
    }

    #[test]
    fn grep_reports_explicit_binary_matches() {
        let workspace = crate::workspace_tempdir().unwrap();
        let cwd = workspace.path();
        fs::write(cwd.join("notes.bin"), b"needle\n\0\n").unwrap();
        let search = |path, pattern| {
            execute(
                &grep_request(&serde_json::json!({"pattern": pattern, "path": path}).to_string()),
                cwd,
                4096,
            )
        };
        assert_eq!(
            search("notes.bin", "needle").output.as_deref(),
            Some("notes.bin: binary file matches")
        );
        assert_eq!(
            search("notes.bin", "other").output.as_deref(),
            Some("(no matches)")
        );
        assert_eq!(
            search(".", "needle").output.as_deref(),
            Some("(no matches)")
        );
    }

    #[cfg(unix)]
    #[test]
    fn grep_reports_an_unreadable_explicit_file_and_skips_it_recursively() {
        use std::os::unix::fs::PermissionsExt;
        let workspace = crate::workspace_tempdir().unwrap();
        let path = workspace.path().join("notes.txt");
        fs::write(&path, "needle").unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o000)).unwrap();
        if fs::File::open(&path).is_ok() {
            return;
        }
        let explicit = execute(
            &grep_request(r#"{"pattern":"needle","path":"notes.txt"}"#),
            workspace.path(),
            4096,
        );
        assert_eq!(explicit.status, ToolStatus::Failed);
        let error = explicit.error.as_deref().unwrap();
        assert!(error.contains("notes.txt"), "{error}");
        assert!(
            error.contains(&fs::File::open(&path).unwrap_err().to_string()),
            "{error}"
        );
        let recursive = execute(
            &grep_request(r#"{"pattern":"needle"}"#),
            workspace.path(),
            4096,
        );
        assert_eq!(recursive.output.as_deref(), Some("(no matches)"));
    }

    #[cfg(unix)]
    #[test]
    fn grep_preserves_literal_backslashes_in_unix_paths() {
        let workspace = crate::workspace_tempdir().unwrap();
        fs::write(workspace.path().join(r"one\two.txt"), "needle").unwrap();
        let result = execute(
            &grep_request(r#"{"pattern":"needle"}"#),
            workspace.path(),
            4096,
        );
        assert_eq!(result.output.as_deref(), Some(r"one\two.txt:1:needle"));
    }

    #[test]
    fn grep_resolves_a_relative_global_excludes_file_from_the_workspace() {
        const CHILD: &str = "DEEPANVIL_TEST_GREP_GLOBAL_CONFIG";
        let workspace = crate::workspace_tempdir().unwrap();
        let cwd = workspace.path();
        if std::env::var_os(CHILD).is_none() {
            let config = cwd.join("gitconfig");
            fs::write(&config, "[core]\n  excludesFile = excludes\n").unwrap();
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "grep::tests::grep_resolves_a_relative_global_excludes_file_from_the_workspace",
                ])
                .env("GIT_CONFIG_GLOBAL", config)
                .env(CHILD, "1")
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stdout)
            );
            return;
        }
        fs::create_dir(cwd.join(".git")).unwrap();
        fs::write(cwd.join("excludes"), "notes.txt\n").unwrap();
        fs::write(cwd.join("notes.txt"), "needle").unwrap();
        let result = execute(&grep_request(r#"{"pattern":"needle"}"#), cwd, 4096);
        assert_eq!(result.output.as_deref(), Some("(no matches)"));
    }

    #[test]
    fn directory_search_keeps_matches_in_utf8_files_with_a_bom() {
        let workspace = crate::workspace_tempdir().unwrap();
        fs::write(
            workspace.path().join("bom.txt"),
            b"\xef\xbb\xbfneedle one\nneedle two\n",
        )
        .unwrap();
        let request = grep_request(r#"{"pattern":"needle"}"#);
        let result = execute(&request, workspace.path(), 4096);
        assert_eq!(
            result.output.as_deref(),
            Some("bom.txt:1:needle one\nbom.txt:2:needle two")
        );
    }

    #[cfg(unix)]
    #[test]
    fn recursive_grep_keeps_native_filenames_in_the_page() {
        use std::os::unix::ffi::OsStrExt;

        let workspace = crate::workspace_tempdir().unwrap();
        for name in ["z.txt", "a\nfile.txt"] {
            fs::write(workspace.path().join(name), "needle\n").unwrap();
        }
        let native = workspace
            .path()
            .join(std::ffi::OsStr::from_bytes(b"b\xff.txt"));
        let (middle, name) = match fs::write(native, "needle\n") {
            Ok(()) => ("b�.txt", None),
            Err(_) if cfg!(target_os = "macos") => ("b-é.txt", Some("b-é.txt")),
            Err(error) => panic!("cannot create byte filename: {error}"),
        };
        if let Some(name) = name {
            fs::write(workspace.path().join(name), "needle\n").unwrap();
        }
        let result = execute(
            &grep_request(r#"{"pattern":"needle","offset":1,"head_limit":1}"#),
            workspace.path(),
            4096,
        );
        assert_eq!(
            result.output.as_deref(),
            Some(
                format!("{middle}:1:needle\n[Showing results 2-2 of 3; use offset=2 to continue]")
