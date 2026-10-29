#![cfg_attr(not(test), allow(dead_code))]

use std::collections::HashMap;
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, JoinHandle};

use crossbeam_channel::{Receiver, Sender, TryRecvError};

use crate::diff_highlight::{
    ParsedDiff, RefinedDiffStyles, compute_parsed_diff_file_scoped_styles,
};
use crate::syntax_highlight::{MAX_HIGHLIGHT_BYTES, SyntaxTheme, content_within_limits};
use crate::terminal_capabilities::TerminalColorLevel;

#[derive(Clone, Debug)]
pub(crate) struct EditHighlightJob {
    pub(crate) job_id: u64,
    pub(crate) tool_id: String,
    pub(crate) message_index: usize,
    pub(crate) message_revision: u64,
    pub(crate) syntax_theme_revision: u64,
    pub(crate) syntax_theme: SyntaxTheme,
    pub(crate) syntax_color_level: TerminalColorLevel,
    pub(crate) absolute_path: PathBuf,
    pub(crate) display_path: String,
    pub(crate) parsed: ParsedDiff,
}

#[derive(Clone, Debug)]
pub(crate) enum EditHighlightOutcome {
    Ready { styles: Arc<RefinedDiffStyles> },
    Failed,
}

#[derive(Clone, Debug)]
pub(crate) struct EditHighlightResult {
    pub(crate) job: EditHighlightJob,
    pub(crate) outcome: EditHighlightOutcome,
}

pub(crate) struct DrainResults {
    pub(crate) results: Vec<EditHighlightResult>,
    pub(crate) disconnected: bool,
}

fn same_job_identity(left: &EditHighlightJob, right: &EditHighlightJob) -> bool {
    left.job_id == right.job_id
        && left.tool_id == right.tool_id
        && left.message_index == right.message_index
        && left.message_revision == right.message_revision
        && left.syntax_theme_revision == right.syntax_theme_revision
        && left.syntax_theme == right.syntax_theme
        && left.syntax_color_level == right.syntax_color_level
        && left.absolute_path == right.absolute_path
        && left.display_path == right.display_path
        && left.parsed == right.parsed
}

fn coalesce_jobs(
    first: EditHighlightJob,
    queued: impl IntoIterator<Item = EditHighlightJob>,
) -> Vec<EditHighlightJob> {
    coalesce_jobs_until_shutdown(first, queued, || false)
        .expect("shutdown callback never requests cancellation")
}

fn coalesce_jobs_until_shutdown(
    first: EditHighlightJob,
    queued: impl IntoIterator<Item = EditHighlightJob>,
    shutdown_requested: impl Fn() -> bool,
) -> Option<Vec<EditHighlightJob>> {
    if shutdown_requested() {
        return None;
    }
    let mut positions = HashMap::new();
    let mut jobs = Vec::new();

    positions.insert(first.tool_id.clone(), 0);
    jobs.push(first);

    let mut queued = queued.into_iter();
    loop {
        if shutdown_requested() {
            return None;
        }
        let Some(job) = queued.next() else {
            break;
        };
        if let Some(position) = positions.get(&job.tool_id).copied() {
            jobs[position] = job;
        } else {
            positions.insert(job.tool_id.clone(), jobs.len());
            jobs.push(job);
        }
    }

    Some(jobs)
}

fn read_capped_utf8_from(reader: impl Read, is_file: bool, metadata_len: u64) -> Option<String> {
    if !is_file || metadata_len > MAX_HIGHLIGHT_BYTES as u64 {
        return None;
    }

    let mut bytes = Vec::with_capacity(metadata_len as usize);
    reader
        .take(MAX_HIGHLIGHT_BYTES as u64 + 1)
        .read_to_end(&mut bytes)
        .ok()?;
    if bytes.len() > MAX_HIGHLIGHT_BYTES {
        return None;
    }

    let text = String::from_utf8(bytes).ok()?;
    content_within_limits(&text).then_some(text)
}

#[cfg(all(test, unix))]
fn read_capped_utf8_with(
    path: &Path,
    open: impl FnOnce(&Path) -> io::Result<std::fs::File>,
) -> Option<String> {
    let file = open(path).ok()?;
    let metadata = file.metadata().ok()?;
    read_capped_utf8_from(file, metadata.is_file(), metadata.len())
}

fn read_capped_utf8(path: &Path) -> Option<String> {
    let file = deepanvil_platform::fs::open_nofollow_nonblocking(path).ok()?;
    let metadata = file.metadata().ok()?;
    read_capped_utf8_from(file, metadata.is_file(), metadata.len())
}

fn run_job(job: &EditHighlightJob) -> EditHighlightOutcome {
    let Some(file_text) = read_capped_utf8(&job.absolute_path) else {
        return EditHighlightOutcome::Failed;
    };
    compute_parsed_diff_file_scoped_styles(
        Path::new(&job.display_path),
        &file_text,
        &job.parsed,
        job.syntax_theme,
        job.syntax_color_level,
    )
    .map(|styles| EditHighlightOutcome::Ready {
        styles: Arc::new(styles),
    })
    .unwrap_or(EditHighlightOutcome::Failed)
}

fn worker_loop(
    job_rx: Receiver<EditHighlightJob>,
    result_tx: Sender<EditHighlightResult>,
    shutdown: Arc<AtomicBool>,
) {
    while !shutdown.load(Ordering::Acquire) {
        let Ok(first) = job_rx.recv() else {
            return;
        };
        let Some(jobs) = coalesce_jobs_until_shutdown(first, job_rx.try_iter(), || {
            shutdown.load(Ordering::Acquire)
        }) else {
            return;
        };
        for job in jobs {
            if shutdown.load(Ordering::Acquire) {
                return;
            }
            let outcome = run_job(&job);
            if result_tx
                .send(EditHighlightResult { job, outcome })
                .is_err()
            {
                return;
            }
        }
    }
}

fn spawn_worker() -> io::Result<(
    Sender<EditHighlightJob>,
    Receiver<EditHighlightResult>,
    JoinHandle<()>,
    Arc<AtomicBool>,
)> {
    spawn_worker_with_runner(worker_loop)
}

fn spawn_worker_with_runner(
    runner: impl FnOnce(Receiver<EditHighlightJob>, Sender<EditHighlightResult>, Arc<AtomicBool>)
    + Send
    + 'static,
) -> io::Result<(
    Sender<EditHighlightJob>,
    Receiver<EditHighlightResult>,
    JoinHandle<()>,
    Arc<AtomicBool>,
)> {
    spawn_worker_with(runner, |worker| {
        thread::Builder::new()
            .name("deepanvil-edit-highlight".to_owned())
            .spawn(worker)
    })
}

fn spawn_worker_with(
    runner: impl FnOnce(Receiver<EditHighlightJob>, Sender<EditHighlightResult>, Arc<AtomicBool>)
    + Send
    + 'static,
    spawner: impl FnOnce(Box<dyn FnOnce() + Send + 'static>) -> io::Result<JoinHandle<()>>,
) -> io::Result<(
    Sender<EditHighlightJob>,
    Receiver<EditHighlightResult>,
    JoinHandle<()>,
    Arc<AtomicBool>,
)> {
    let (job_tx, job_rx) = crossbeam_channel::unbounded();
    let (result_tx, result_rx) = crossbeam_channel::unbounded();
    let shutdown = Arc::new(AtomicBool::new(false));
    let worker_shutdown = Arc::clone(&shutdown);
    let worker = spawner(Box::new(move || runner(job_rx, result_tx, worker_shutdown)))?;
    Ok((job_tx, result_rx, worker, shutdown))
}

pub(crate) struct EditHighlightRuntime {
    job_tx: Option<Sender<EditHighlightJob>>,
    result_rx: Option<Receiver<EditHighlightResult>>,
    worker: Option<JoinHandle<()>>,
    shutdown: Arc<AtomicBool>,
    pending: HashMap<String, EditHighlightJob>,
    next_job_id: u64,
    #[cfg(test)]
    successful_submit_count: usize,
}

impl EditHighlightRuntime {
    pub(crate) fn new() -> io::Result<Self> {
        Self::new_with_channels(spawn_worker()?)
    }

    fn new_with_channels(
        (job_tx, result_rx, worker, shutdown): (
            Sender<EditHighlightJob>,
            Receiver<EditHighlightResult>,
            JoinHandle<()>,
            Arc<AtomicBool>,
        ),
    ) -> io::Result<Self> {
        Ok(Self {
            job_tx: Some(job_tx),
            result_rx: Some(result_rx),
            worker: Some(worker),
            shutdown,
            pending: HashMap::new(),
            next_job_id: 1,
            #[cfg(test)]
            successful_submit_count: 0,
        })
    }

    #[cfg(test)]
    fn new_with_worker(
        runner: impl FnOnce(Receiver<EditHighlightJob>, Sender<EditHighlightResult>) + Send + 'static,
    ) -> io::Result<Self> {
        Self::new_with_channels(spawn_worker_with_runner(
            move |job_rx, result_tx, _shutdown| {
                runner(job_rx, result_tx);
            },
        )?)
    }

    #[cfg(test)]
    fn new_with_shutdown_worker(
        runner: impl FnOnce(Receiver<EditHighlightJob>, Sender<EditHighlightResult>, Arc<AtomicBool>)
        + Send
        + 'static,
    ) -> io::Result<Self> {
        Self::new_with_channels(spawn_worker_with_runner(runner)?)
    }

    #[cfg(test)]
    fn new_with_spawner(
        spawner: impl FnOnce(Box<dyn FnOnce() + Send + 'static>) -> io::Result<JoinHandle<()>>,
    ) -> io::Result<Self> {
        Self::new_with_channels(spawn_worker_with(worker_loop, spawner)?)
    }

    pub(crate) fn allocate_job_id(&mut self) -> u64 {
        let job_id = self.next_job_id.max(1);
        self.next_job_id = job_id.wrapping_add(1).max(1);
        job_id
    }

    pub(crate) fn submit(&mut self, job: EditHighlightJob) -> bool {
        let submitted = self
            .job_tx
            .as_ref()
            .is_some_and(|job_tx| job_tx.send(job.clone()).is_ok());
        if !submitted {
            self.job_tx = None;
            self.pending.clear();
            return false;
        }
        #[cfg(test)]
        {
            self.successful_submit_count = self.successful_submit_count.saturating_add(1);
        }
        self.pending.insert(job.tool_id.clone(), job);
        true
    }

    pub(crate) fn drain_results(&mut self) -> DrainResults {
        let mut results = Vec::new();
        let result_rx = self
            .result_rx
            .as_ref()
            .expect("edit highlight result receiver available while runtime is live");
        let disconnected = loop {
            match result_rx.try_recv() {
                Ok(result) => results.push(result),
                Err(TryRecvError::Empty) => break false,
                Err(TryRecvError::Disconnected) => break true,
            }
        };
        if disconnected {
            self.pending.retain(|_, pending| {
                results
                    .iter()
                    .any(|result| same_job_identity(pending, &result.job))
            });
        }
        DrainResults {
            results,
            disconnected,
        }
    }

    pub(crate) fn has_pending(&self) -> bool {
        !self.pending.is_empty()
    }

    pub(crate) fn pending_count(&self) -> usize {
        self.pending.len()
    }

    pub(crate) fn pending_matches(&self, job: &EditHighlightJob) -> bool {
        self.pending
            .get(&job.tool_id)
            .is_some_and(|pending| same_job_identity(pending, job))
    }

    pub(crate) fn finish_pending(&mut self, job: &EditHighlightJob) -> bool {
        if !self.pending_matches(job) {
            return false;
        }
        self.pending.remove(&job.tool_id);
        true
    }

    pub(crate) fn clear_pending(&mut self) {
        self.pending.clear();
    }

    pub(crate) fn cancel_pending_for_message(
        &mut self,
        message_index: usize,
        message_revision: u64,
    ) -> bool {
        let before = self.pending.len();
        self.pending.retain(|_, pending| {
            pending.message_index != message_index || pending.message_revision != message_revision
        });
        self.pending.len() != before
    }

    #[cfg(test)]
    pub(crate) fn pending_job(&self, tool_id: &str) -> Option<EditHighlightJob> {
        self.pending.get(tool_id).cloned()
    }

    #[cfg(test)]
    pub(crate) fn successful_submit_count(&self) -> usize {
        self.successful_submit_count
    }

    #[cfg(test)]
    pub(crate) fn disconnected_for_test() -> Self {
        let (job_tx, job_rx) = crossbeam_channel::unbounded();
        drop(job_rx);
        let (_result_tx, result_rx) = crossbeam_channel::unbounded();
        Self {
            job_tx: Some(job_tx),
            result_rx: Some(result_rx),
            worker: None,
            shutdown: Arc::new(AtomicBool::new(false)),
            pending: HashMap::new(),
            next_job_id: 1,
            successful_submit_count: 0,
        }
    }
}

impl Drop for EditHighlightRuntime {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Release);
        self.job_tx.take();
        self.result_rx.take();
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::io::{self, Read};
    use std::path::{Path, PathBuf};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::Duration;

    use crossbeam_channel::RecvTimeoutError;
    use ratatui::text::Span;

    #[cfg(unix)]
    use std::io::Write;
    #[cfg(unix)]
    use std::process::Command;

    #[cfg(unix)]
    use super::read_capped_utf8_with;
    use super::{
        DrainResults, EditHighlightJob, EditHighlightOutcome, EditHighlightResult,
        EditHighlightRuntime, coalesce_jobs, coalesce_jobs_until_shutdown, read_capped_utf8_from,
        run_job, spawn_worker,
    };
    use crate::diff_highlight::{RefinedDiffStyles, parse_unified_diff};
    use crate::syntax_highlight::{
        MAX_HIGHLIGHT_BYTES, MAX_HIGHLIGHT_LINE_BYTES, MAX_HIGHLIGHT_LINES, SyntaxTheme,
        highlighter_for_path,
    };
    use crate::terminal_capabilities::{TerminalColorLevel, syntax_style_revision};

    const MATCHING_DIFF: &str = "\
--- a/src/item.py
+++ b/src/item.py
@@ -1 +1 @@
-value: int = 1
+value: int = 42
";

    fn job(
        job_id: u64,
        tool_id: &str,
        absolute_path: PathBuf,
        display_path: &str,
        diff: &str,
    ) -> EditHighlightJob {
        EditHighlightJob {
            job_id,
            tool_id: tool_id.to_owned(),
            message_index: 2,
            message_revision: 7,
            syntax_theme_revision: syntax_style_revision(
                SyntaxTheme::OneHalfDark,
                TerminalColorLevel::TrueColor,
            ),
            syntax_theme: SyntaxTheme::OneHalfDark,
            syntax_color_level: TerminalColorLevel::TrueColor,
            absolute_path,
            display_path: display_path.to_owned(),
            parsed: parse_unified_diff(diff),
        }
    }

    fn assert_same_job(actual: &EditHighlightJob, expected: &EditHighlightJob) {
        assert_eq!(actual.job_id, expected.job_id);
        assert_eq!(actual.tool_id, expected.tool_id);
        assert_eq!(actual.message_index, expected.message_index);
        assert_eq!(actual.message_revision, expected.message_revision);
        assert_eq!(actual.syntax_theme_revision, expected.syntax_theme_revision);
        assert_eq!(actual.syntax_theme, expected.syntax_theme);
        assert_eq!(actual.syntax_color_level, expected.syntax_color_level);
        assert_eq!(actual.absolute_path, expected.absolute_path);
        assert_eq!(actual.display_path, expected.display_path);
        assert_eq!(actual.parsed, expected.parsed);
    }

    fn ready_styles(outcome: EditHighlightOutcome) -> Arc<RefinedDiffStyles> {
        match outcome {
            EditHighlightOutcome::Ready { styles } => styles,
            EditHighlightOutcome::Failed => panic!("expected ready highlight result"),
        }
    }

    fn assert_failed(job: &EditHighlightJob) {
        assert!(matches!(run_job(job), EditHighlightOutcome::Failed));
    }

    fn exact_byte_limit_text() -> String {
        let mut text = String::from("value: int = 42\n");
        let full_line = format!("{}\n", "x".repeat(MAX_HIGHLIGHT_LINE_BYTES - 1));
        while text.len() + full_line.len() <= MAX_HIGHLIGHT_BYTES {
            text.push_str(&full_line);
        }
        text.push_str(&"x".repeat(MAX_HIGHLIGHT_BYTES - text.len()));
        assert_eq!(text.len(), MAX_HIGHLIGHT_BYTES);
        assert!(text.lines().count() < MAX_HIGHLIGHT_LINES);
        assert!(
            text.lines()
                .all(|line| line.len() <= MAX_HIGHLIGHT_LINE_BYTES)
        );
        text
    }

    struct CountingReader {
        remaining: usize,
        bytes_read: Arc<AtomicUsize>,
    }

    impl Read for CountingReader {
        fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
            let count = buffer.len().min(self.remaining);
            buffer[..count].fill(b'x');
            self.remaining -= count;
            self.bytes_read.fetch_add(count, Ordering::SeqCst);
            Ok(count)
        }
    }

    struct PanicReader;

    impl Read for PanicReader {
        fn read(&mut self, _buffer: &mut [u8]) -> io::Result<usize> {
            panic!("metadata guard must reject before reading the handle")
        }
    }

    #[test]
    fn coalescing_keeps_latest_full_job_in_original_fifo_key_order() {
        let first = job(1, "edit-a", PathBuf::from("/first-a"), "first-a.py", "");
        let mut latest_a = job(
            2,
            "edit-a",
            PathBuf::from("/latest-a"),
            "latest-a.rs",
            "--- a/latest-a.rs\n+++ b/latest-a.rs\n@@ -1 +1 @@\n-old\n+new\n",
        );
        latest_a.message_index = 12;
        latest_a.message_revision = 17;
        latest_a.syntax_theme = SyntaxTheme::OneHalfLight;
        latest_a.syntax_color_level = TerminalColorLevel::Ansi256;
        latest_a.syntax_theme_revision =
            syntax_style_revision(SyntaxTheme::OneHalfLight, latest_a.syntax_color_level);
        let latest_b = job(
            3,
            "edit-b",
            PathBuf::from("/latest-b"),
            "latest-b.py",
            MATCHING_DIFF,
        );

        let coalesced = coalesce_jobs(first, [latest_a.clone(), latest_b.clone()]);

        assert_eq!(coalesced.len(), 2);
        assert_same_job(&coalesced[0], &latest_a);
        assert_same_job(&coalesced[1], &latest_b);
    }

    #[test]
    fn coalescing_replacement_after_another_key_keeps_original_key_position() {
        let first = job(1, "edit-a", PathBuf::from("/a1"), "a1.py", "");
        let middle_b = job(3, "edit-b", PathBuf::from("/b"), "b.py", "");
        let latest_a = job(4, "edit-a", PathBuf::from("/a4"), "a4.py", MATCHING_DIFF);

        let coalesced = coalesce_jobs(
            first,
            [
                job(2, "edit-a", PathBuf::from("/a2"), "a2.py", ""),
                middle_b.clone(),
                latest_a.clone(),
            ],
        );

        assert_eq!(coalesced.len(), 2);
        assert_same_job(&coalesced[0], &latest_a);
        assert_same_job(&coalesced[1], &middle_b);
    }

    #[test]
    fn run_job_returns_exact_ready_style_map_for_matching_python_file() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("item.py");
        std::fs::write(&path, "value: int = 42\n").unwrap();
        let job = job(1, "edit-a", path, "src/item.py", MATCHING_DIFF);

        let styles = ready_styles(run_job(&job));
        let mut highlighter = highlighter_for_path(
            Path::new("src/item.py"),
            SyntaxTheme::OneHalfDark,
            TerminalColorLevel::TrueColor,
        )
        .expect("known Python syntax");
        let expected = highlighter
            .highlight_line("value: int = 42")
            .expect("highlighted Python line");

        assert_eq!(styles.len(), 1);
        assert_eq!(styles.get(&1), Some(&expected));
        assert_eq!(
            styles[&1]
                .iter()
                .map(|span| span.content.as_ref())
                .collect::<String>(),
            "value: int = 42"
        );
    }

    #[test]
    fn run_job_fails_for_missing_file() {
        let directory = tempfile::tempdir().unwrap();
        assert_failed(&job(
            1,
            "missing",
            directory.path().join("missing.py"),
            "src/item.py",
            MATCHING_DIFF,
        ));
    }

    #[test]
    fn run_job_fails_for_non_file_path() {
        let directory = tempfile::tempdir().unwrap();
        assert_failed(&job(
            1,
            "directory",
            directory.path().to_path_buf(),
            "src/item.py",
            MATCHING_DIFF,
        ));
    }

    #[cfg(unix)]
    #[test]
    fn run_job_rejects_final_component_symlink() {
        use std::os::unix::fs::symlink;

