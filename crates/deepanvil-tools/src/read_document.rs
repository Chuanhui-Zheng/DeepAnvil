//! `read_document`: the text of a PDF, Word, PowerPoint or image file, as
//! DeepSeek's OCR API recognizes it.
//!
//! The file is uploaded, so this is a network tool: plan mode refuses it and
//! suggest mode asks first, as for the other DeepSeek APIs the tools call.

use std::collections::{HashMap, VecDeque};
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, LazyLock, Mutex, PoisonError};
use std::time::{Duration, SystemTime};

use serde::Deserialize;

use deepanvil_core::tool_types::{ToolRequest, ToolResult, ToolResultKind, ToolServiceUsage};

use crate::deepseek_web::{
    self, DeepSeekWebAccess, DeepSeekWebError, OcrResult, OcrUpload, OcrUploadError,
};
use crate::ocr_disk_cache;
use crate::read_file::render_lines;
use crate::resolve_workspace_read_path;

/// The largest file DeepSeek OCR accepts.
const MAX_OCR_BYTES: u64 = 100 * 1024 * 1024;
/// How many recognized documents the process keeps, so that reading one in
/// `offset`/`limit` chunks pays for its recognition once.
const OCR_CACHE_DOCUMENTS: usize = 8;
/// How often a read waiting for another read's recognition checks whether it
/// was cancelled.
const PENDING_POLL: Duration = Duration::from_millis(25);

#[derive(Debug, Default, Deserialize)]
struct ReadDocumentArgs {
    path: Option<String>,
    offset: Option<usize>,
    limit: Option<usize>,
}

/// What to call a file that `read_document` reads, by its extension; `None`
/// for any other file.
pub(crate) fn document_kind(path: &Path) -> Option<&'static str> {
    let extension = path.extension()?.to_str()?.to_ascii_lowercase();
    match extension.as_str() {
        "pdf" => Some("a PDF"),
        "doc" | "docx" => Some("a Word"),
        "ppt" | "pptx" => Some("a PowerPoint"),
        "png" | "jpg" | "jpeg" | "webp" | "gif" | "bmp" | "tif" | "tiff" => Some("an image"),
        _ => None,
    }
}

/// Reads a document through DeepSeek OCR, or from the cache when this process
/// already recognized the same file. `offset` and `limit` count the lines of
/// the recognized text, as `read_file` counts a file's lines.
pub fn execute_or_cancel(
    request: &ToolRequest,
    cwd: &Path,
    max_bytes: usize,
    deepseek: Option<&DeepSeekWebAccess>,
    should_cancel: impl Fn() -> bool,
) -> ToolResult {
    let args = request
        .raw_arguments
        .as_deref()
        .and_then(|raw| serde_json::from_str::<ReadDocumentArgs>(raw).ok())
        .unwrap_or_default();
    let target = args.path.as_deref().or(request.target.as_deref());
    let workspace = match resolve_workspace_read_path(cwd, target) {
        Ok(path) => path,
        Err(error) => return ToolResult::failed(request, error, None),
    };
    let path = &workspace.path;
    let Some(kind) = document_kind(path) else {
        return ToolResult::failed(
            request,
            format!(
                "{} is not a PDF, Word, PowerPoint or image file; read it with read_file",
                path.display()
            ),
            None,
        );
    };
    let failed = |error: &dyn std::fmt::Display| {
        ToolResult::failed(
            request,
            format!("failed to read {}: {error}", path.display()),
            None,
        )
    };
    let too_large = |size: u64| {
        ToolResult::failed(
            request,
            format!(
                "{} has {size} bytes, and DeepSeek OCR reads files up to 100 MiB ({MAX_OCR_BYTES} bytes)",
                path.display()
            ),
            None,
        )
    };
    let (mut file, size) = match crate::workspace_read::open_read_file(&workspace) {
        Ok(opened) => opened,
        Err(error) => return failed(&error),
    };
    let Some(access) = deepseek else {
        return ToolResult::failed(
            request,
            format!(
                "{} is {kind} file; DeepAnvil reads these through DeepSeek's OCR API, which needs the official DeepSeek endpoint (https://api.deepseek.com) with an API key and [tools] deepseek_web on.",
                path.display()
            ),
            None,
        );
    };
    if size > MAX_OCR_BYTES {
        return too_large(size);
    }
    let file_name = path
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_default();
    let key = OcrKey {
        path: workspace.canonical,
        size,
        modified: file
            .metadata()
            .ok()
            .and_then(|metadata| metadata.modified().ok()),
    };
    // Only a recognition this read asked DeepSeek for is billed to it; a
    // cached one, or one another read made, costs it nothing.
    let (result, billed_pages) = match claim_recognition(&key, &should_cancel) {
        Claim::Done(result) => (result, 0),
        Claim::Failed(message) => {
            return ToolResult::failed(
                request,
                format!(
                    "DeepSeek OCR could not read {}: {message}; a parallel read of this file got that answer, so this read did not try again",
                    path.display()
                ),
                None,
            );
        }
        Claim::Cancelled => {
            return ToolResult::cancelled(request, "read_document was cancelled", None);
        }
        // The reads waiting for this recognition take its outcome from the
        // claim; one given up without an outcome lets one of them try.
        Claim::Yours(recognizing) => {
            let upload = match OcrUpload::read(&file_name, &mut file, size, MAX_OCR_BYTES) {
                Ok(upload) => upload,
                Err(OcrUploadError::TooLarge(observed)) => return too_large(observed),
                Err(OcrUploadError::Io(error)) => return failed(&error),
            };
            drop(file);
            // A read cancelled while it loaded the file need not hash it, nor
            // ask the disk cache or DeepSeek.
            if should_cancel() {
                return ToolResult::cancelled(request, "read_document was cancelled", None);
            }
            // A copy of the file, or a read in another process, may have
            // recognized the same content already.
            let disk_key = ocr_disk_cache::content_key(upload.file_bytes());
            let (result, billed_pages) = match ocr_disk_cache::load(&disk_key) {
                Some(result) => (result, 0),
                None => {
                    let runtime = match tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                    {
                        Ok(runtime) => runtime,
                        Err(error) => {
                            return ToolResult::failed(
                                request,
                                format!("failed to start the OCR runtime: {error}"),
                                None,
                            );
                        }
                    };
                    match runtime.block_on(deepseek_web::ocr(access, upload, &should_cancel)) {
                        Ok(result) => {
                            if keeps_on_disk(&result) {
                                ocr_disk_cache::store(&disk_key, &result);
                            }
                            // DeepSeek bills the pages it counted.
                            let billed_pages =
                                u32::try_from(result.page_count.unwrap_or(result.pages.len()))
                                    .unwrap_or(u32::MAX);
                            (result, billed_pages)
                        }
                        Err(DeepSeekWebError::Cancelled) => {
                            return ToolResult::cancelled(
                                request,
                                "read_document was cancelled",
                                None,
                            );
                        }
                        Err(DeepSeekWebError::Failed(message)) => {
                            let error = format!(
                                "DeepSeek OCR could not read {}: {message}",
                                path.display()
                            );
                            recognizing.finish(AttemptOutcome::Failed(message));
                            return ToolResult::failed(request, error, None);
                        }
                    }
                }
            };
            let result = Arc::new(result);
            lock_cache().insert(key, Arc::clone(&result));
            recognizing.finish(AttemptOutcome::Recognized(Arc::clone(&result)));
            (result, billed_pages)
        }
    };
    let (output, truncated) = render_lines(
        &render_ocr(&file_name, &result),
        args.offset,
        args.limit,
        max_bytes,
    );
    let kind = if truncated {
        ToolResultKind::Truncated
    } else {
        ToolResultKind::Success
    };
    ToolResult::completed_kind(request, output, truncated, kind).with_service_usage(
        ToolServiceUsage {
            deepseek_ocr_pages: billed_pages,
            ..ToolServiceUsage::default()
        },
    )
}

/// Whether a recognition may outlive the process. One with no pages, or
/// fewer than DeepSeek counted, may come out whole next time, so it stays in
/// memory only and a later session tries again.
fn keeps_on_disk(result: &OcrResult) -> bool {
    !result.pages.is_empty()
        && result
            .page_count
            .is_none_or(|counted| counted <= result.pages.len())
}

/// The text `read_document` shows for a recognized document: a header, which
/// says when DeepSeek counted more pages than it returned, then each page
/// under its marker, numbered as DeepSeek numbers it.
fn render_ocr(file_name: &str, result: &OcrResult) -> String {
    let returned = result.pages.len();
    let mut text = match result.page_count {
        Some(counted) if counted > returned => format!(
            "[Text recognized by DeepSeek OCR from {file_name}: {returned} of {counted} page(s); DeepSeek returned no text for the rest]\n"
        ),
        _ => format!("[Text recognized by DeepSeek OCR from {file_name}: {returned} page(s)]\n"),
    };
    for page in &result.pages {
        let number = page.number;
        let _ = write!(text, "\n--- Page {number} ---\n");
        let page_text = page.text.trim_matches(['\r', '\n']);
        if page_text.trim().is_empty() {
            text.push_str("[no text on this page]\n");
        } else {
            text.push_str(page_text);
            text.push('\n');
        }
        if !page.complete {
            let _ = writeln!(
                text,
                "[page {number} was cut short: DeepSeek OCR stopped at its output limit]"
            );
        }
    }
    text
}

/// A recognized file: where it is, and its size and modification time when
/// it was read, so that a changed file is recognized again.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct OcrKey {
    path: PathBuf,
    size: u64,
    modified: Option<SystemTime>,
}

/// The documents recognized most recently, newest first, and the files whose
/// recognition is under way.
#[derive(Default)]
struct OcrCache {
    entries: VecDeque<(OcrKey, Arc<OcrResult>)>,
    pending: HashMap<OcrKey, Arc<Attempt>>,
}

impl OcrCache {
    fn get(&mut self, key: &OcrKey) -> Option<Arc<OcrResult>> {
        let position = self.entries.iter().position(|(cached, _)| cached == key)?;
        let entry = self.entries.remove(position)?;
        let pages = Arc::clone(&entry.1);
        self.entries.push_front(entry);
        Some(pages)
    }

    fn insert(&mut self, key: OcrKey, pages: Arc<OcrResult>) {
        self.entries.retain(|(cached, _)| cached != &key);
        self.entries.push_front((key, pages));
        self.entries.truncate(OCR_CACHE_DOCUMENTS);
    }
}

/// The cache, and the signal that a recognition under way has ended.
static OCR_CACHE: LazyLock<(Mutex<OcrCache>, Condvar)> = LazyLock::new(Default::default);

fn lock_cache() -> std::sync::MutexGuard<'static, OcrCache> {
    OCR_CACHE.0.lock().unwrap_or_else(PoisonError::into_inner)
}

/// How a recognition that other reads waited for ended.
#[derive(Clone)]
enum AttemptOutcome {
    /// DeepSeek recognized the file.
    Recognized(Arc<OcrResult>),
    /// DeepSeek could not read the file, for this reason. The reads that
    /// waited fail with it instead of each trying again in turn, which would
    /// take up to three minutes apiece.
    Failed(String),
    /// The read stopped for its own reasons, such as its cancellation or a
    /// local error, so a waiting read recognizes the file itself.
    Abandoned,
}

/// One recognition under way, which the reads waiting for it share.
#[derive(Default)]
struct Attempt {
    outcome: Mutex<Option<AttemptOutcome>>,
}

impl Attempt {
    fn outcome(&self) -> Option<AttemptOutcome> {
        self.outcome
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

/// What a read finds when it asks for a file's recognition.
enum Claim {
    /// Another read already recognized the file.
    Done(Arc<OcrResult>),
    /// DeepSeek could not read the file for the read this one waited for.
    Failed(String),
    /// The read was cancelled before it began to recognize the file.
    Cancelled,
    /// Nobody is recognizing the file: this read does, while it holds this.
    Yours(PendingRecognition),
}

/// Waits while another read recognizes the same file, so that parallel reads
/// of one document pay for one recognition, and share its failure.
fn claim_recognition(key: &OcrKey, should_cancel: &dyn Fn() -> bool) -> Claim {
    let (_, ended) = &*OCR_CACHE;
    let mut cache = lock_cache();
    let mut awaited: Option<Arc<Attempt>> = None;
    loop {
        if let Some(attempt) = &awaited {
            match attempt.outcome() {
                Some(AttemptOutcome::Recognized(result)) => return Claim::Done(result),
                Some(AttemptOutcome::Failed(message)) => return Claim::Failed(message),
                Some(AttemptOutcome::Abandoned) => awaited = None,
                None => {}
            }
        }
        if let Some(result) = cache.get(key) {
            return Claim::Done(result);
        }
        // Before the claim: a cancelled read neither reads nor hashes the
        // file.
        if should_cancel() {
            return Claim::Cancelled;
        }
        if awaited.is_none() {
            match cache.pending.get(key) {
                Some(attempt) => awaited = Some(Arc::clone(attempt)),
                None => {
                    let attempt = Arc::new(Attempt::default());
                    cache.pending.insert(key.clone(), Arc::clone(&attempt));
                    return Claim::Yours(PendingRecognition {
                        key: key.clone(),
                        attempt,
                    });
                }
            }
        }
        cache = ended
            .wait_timeout(cache, PENDING_POLL)
            .unwrap_or_else(PoisonError::into_inner)
            .0;
    }
}

/// A recognition under way. Dropping it, however the recognition ended,
/// frees the file and wakes the reads waiting for it; one given up without
/// an outcome lets one of them try.
struct PendingRecognition {
    key: OcrKey,
    attempt: Arc<Attempt>,
}

impl PendingRecognition {
    /// Tells the waiting reads how the recognition ended.
    fn finish(&self, outcome: AttemptOutcome) {
        *self
            .attempt
            .outcome
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(outcome);
    }
}

impl Drop for PendingRecognition {
    fn drop(&mut self) {
        self.attempt
            .outcome
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get_or_insert(AttemptOutcome::Abandoned);
        let mut cache = lock_cache();
        if cache
            .pending
            .get(&self.key)
            .is_some_and(|pending| Arc::ptr_eq(pending, &self.attempt))
        {
            cache.pending.remove(&self.key);
        }
        drop(cache);
        OCR_CACHE.1.notify_all();
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    use deepanvil_core::approval_types::ActionKind;
    use deepanvil_core::tool_types::{ToolName, ToolResultKind, ToolStatus};
    use serde_json::json;

    use super::*;
    use crate::deepseek_web::OcrPage;
    use std::time::{Duration, Instant};

    fn read_request(id: &str, raw_arguments: &str) -> ToolRequest {
        ToolRequest {
            id: id.to_string(),
            name: ToolName::ReadDocument,
            action: ActionKind::Network,
            target: None,
            raw_arguments: Some(raw_arguments.to_string()),
        }
    }

    /// A workspace holding one file, `name`, with `bytes`.
    fn workspace_with(name: &str, bytes: &[u8]) -> tempfile::TempDir {
        let cwd = crate::workspace_tempdir().expect("temp workspace");
        fs::write(cwd.path().join(name), bytes).expect("write document fixture");
        cwd
    }

    fn ocr_reply(pages: serde_json::Value) -> (u16, String) {
        (
            200,
            json!({"object": "ocr.result", "pages": pages}).to_string(),
        )
    }

    #[cfg(unix)]
    #[test]
    fn in_workspace_links_still_read() {
        let cwd = workspace_with("report.pdf", b"%PDF-1.4 linked fixture");
        fs::write(cwd.path().join("notes.txt"), "linked text\n").unwrap();
        use std::os::unix::fs::symlink;

        symlink("report.pdf", cwd.path().join("linked.pdf")).unwrap();
        symlink("notes.txt", cwd.path().join("linked.txt")).unwrap();

        let mut request = read_request("linked", r#"{"path":"linked.txt"}"#);
        request.name = ToolName::ReadFile;
        request.action = ActionKind::Read;
        let result = crate::read_file::execute(&request, cwd.path(), 4096);
        assert_eq!(result.status, ToolStatus::Completed, "{:?}", result.error);
        assert!(result.output.unwrap().contains("linked text"));

        let fixture = crate::test_http::serve(vec![ocr_reply(json!([
            {"index": 0, "text": "linked document", "finish_reason": "stop"},
        ]))]);
        let access = DeepSeekWebAccess::for_test(&fixture.origin, "sk-test");
        let result = execute_or_cancel(
            &read_request("linked", r#"{"path":"linked.pdf"}"#),
            cwd.path(),
            4096,
            Some(&access),
            || false,
        );
        assert_eq!(result.status, ToolStatus::Completed, "{:?}", result.error);
        assert!(result.output.unwrap().contains("linked document"));

        request.name = ToolName::Grep;
        request.raw_arguments = Some(r#"{"path":"linked.txt","pattern":"linked text"}"#.into());
        let result = crate::grep::execute(&request, cwd.path(), 4096);
        assert_eq!(result.output.as_deref(), Some("linked.txt:1:linked text"));
    }

    #[test]
    fn read_document_reads_a_pdf_through_ocr() {
        let cwd = workspace_with("report.pdf", b"%PDF-1.4 fixture");
        let fixture = crate::test_http::serve(vec![ocr_reply(json!([
            {
                "index": 0,
                "text": "<｜ref｜>Revenue<｜/ref｜><｜box｜>[[52, 40, 948, 96]]<｜/box｜>\nup 12%\n",
                "finish_reason": "stop",
            },
            {"index": 1, "text": "Outlook", "finish_reason": "length"},
            {"index": 2, "text": "", "finish_reason": "stop"},
        ]))]);
        let access = DeepSeekWebAccess::for_test(&fixture.origin, "sk-test");

        let result = execute_or_cancel(
            &read_request("ocr", r#"{"path":"report.pdf"}"#),
            cwd.path(),
            64 * 1024,
            Some(&access),
            || false,
        );

        assert_eq!(result.status, ToolStatus::Completed, "{:?}", result.error);
        assert_eq!(result.kind, ToolResultKind::Success);
        assert_eq!(
            result.output.as_deref(),
            Some(
                "[Text recognized by DeepSeek OCR from report.pdf: 3 page(s)]\n\
                 \n--- Page 1 ---\nRevenue\nup 12%\n\
                 \n--- Page 2 ---\nOutlook\n[page 2 was cut short: DeepSeek OCR stopped at its output limit]\n\
                 \n--- Page 3 ---\n[no text on this page]\n"
            )
        );
        assert_eq!(fixture.requests().len(), 1);
    }

    #[test]
    fn read_document_says_when_pages_are_missing() {
        let cwd = workspace_with("report.pdf", b"%PDF-1.4 gaps");
        let fixture = crate::test_http::serve(vec![(
            200,
            json!({"object": "ocr.result", "page_count": 3, "pages": [
                {"index": 0, "text": "A", "finish_reason": "stop"},
                {"index": 2, "text": "C", "finish_reason": "stop"},
            ]})
            .to_string(),
        )]);
        let access = DeepSeekWebAccess::for_test(&fixture.origin, "sk-test");

        let result = execute_or_cancel(
            &read_request("gaps", r#"{"path":"report.pdf"}"#),
            cwd.path(),
            64 * 1024,
            Some(&access),
            || false,
        );

        assert_eq!(
            result.output.as_deref(),
            Some(
                "[Text recognized by DeepSeek OCR from report.pdf: 2 of 3 page(s); DeepSeek returned no text for the rest]\n\n--- Page 1 ---\nA\n\n--- Page 3 ---\nC\n"
            ),
            "{:?}",
            result.error
        );
        fixture.requests();
    }

    #[test]
    fn read_document_reports_the_pages_deepseek_bills() {
        let cwd = crate::workspace_tempdir().expect("temp workspace");
        fs::write(cwd.path().join("counted.pdf"), b"%PDF counted").expect("a document");
        fs::write(cwd.path().join("listed.pdf"), b"%PDF listed").expect("a document");
        let fixture = crate::test_http::serve(vec![
            (
                200,
                json!({"object": "ocr.result", "page_count": 3, "pages": [
                    {"index": 0, "text": "A", "finish_reason": "stop"},
                    {"index": 2, "text": "C", "finish_reason": "stop"},
                ]})
                .to_string(),
            ),
            ocr_reply(json!([
                {"index": 0, "text": "A", "finish_reason": "stop"},
                {"index": 1, "text": "B", "finish_reason": "stop"},
            ])),
        ]);
        let access = DeepSeekWebAccess::for_test(&fixture.origin, "sk-test");
        let read = |id: &str, path: &str| {
            execute_or_cancel(
                &read_request(id, &json!({ "path": path }).to_string()),
                cwd.path(),
                64 * 1024,
                Some(&access),
                || false,
            )
        };

        let counted = read("counted", "counted.pdf");
        let listed = read("listed", "listed.pdf");

        assert_eq!(
            counted.service_usage.deepseek_ocr_pages, 3,
            "DeepSeek bills the pages it counted: {:?}",
            counted.error
        );
        assert_eq!(
            listed.service_usage.deepseek_ocr_pages, 2,
            "without a count, the pages it returned: {:?}",
            listed.error
        );
        fixture.requests();
    }

    #[test]
    fn a_cached_read_is_not_billed() {
        let cwd = workspace_with("again.pdf", b"%PDF again");
        let fixture = crate::test_http::serve(vec![ocr_reply(json!([
            {"index": 0, "text": "once", "finish_reason": "stop"},
        ]))]);
        let access = DeepSeekWebAccess::for_test(&fixture.origin, "sk-test");
        let read = |id: &str| {
            execute_or_cancel(
                &read_request(id, r#"{"path":"again.pdf"}"#),
                cwd.path(),
                64 * 1024,
                Some(&access),
                || false,
            )
        };

        let first = read("first");
        let again = read("again");

        assert_eq!(
            first.service_usage.deepseek_ocr_pages, 1,
            "{:?}",
            first.error
        );
        assert_eq!(again.status, ToolStatus::Completed, "{:?}", again.error);
        assert_eq!(
            again.service_usage.deepseek_ocr_pages, 0,
            "a read served from the cache costs nothing"
        );
        assert_eq!(fixture.requests().len(), 1);
    }

    /// The key `read_document` claims for the file at `path`.
    fn claim_key(path: &Path) -> OcrKey {
        let metadata = fs::metadata(path).expect("the document");
        OcrKey {
            path: path.canonicalize().expect("a canonical path"),
            size: metadata.len(),
            modified: metadata.modified().ok(),
        }
    }

    /// Waits until a read has claimed `key`, so that the next read finds the
    /// recognition under way, however late the first thread started.
    fn wait_until_claimed(key: &OcrKey) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while !lock_cache().pending.contains_key(key) {
            assert!(
                Instant::now() < deadline,
                "the first read never claimed the file"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// Reads `path` in `cwd` on a new thread, as a parallel tool call does.
    fn read_in_thread(
        id: &'static str,
