use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::time::{Duration, Instant};

use ratatui::style::{Color, Style};
use ratatui::text::{Line, Span};
use similar::{ChangeTag, TextDiff};

use crate::syntax_highlight::{
    LineHighlighter, MAX_HIGHLIGHT_BYTES, MAX_HIGHLIGHT_LINES, StyledSourceLine, SyntaxTheme,
    content_within_limits, highlighter_for_path,
};
use crate::terminal_capabilities::TerminalColorLevel;
use crate::theme::Theme;

const MAX_RENDERED_DIFF_LINES: usize = 80;
const TRUNCATION_MARKER: &str = "    [... diff truncated ...]";
const INLINE_DIFF_DEADLINE: Duration = Duration::from_millis(5);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum DiffLineKind {
    Context,
    Insert,
    Delete,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct DiffSourceLine {
    pub(crate) kind: DiffLineKind,
    pub(crate) old_line: Option<usize>,
    pub(crate) new_line: Option<usize>,
    pub(crate) content: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum DiffHunkEntry {
    Source(DiffSourceLine),
    Metadata(String),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct ReplacementCluster {
    delete_start: usize,
    delete_end: usize,
    insert_start: usize,
    insert_end: usize,
}

fn replacement_clusters(entries: &[DiffHunkEntry]) -> Vec<ReplacementCluster> {
    let mut clusters = Vec::new();
    let mut index = 0;
    while index < entries.len() {
        let delete_start = index;
        while matches!(
            entries.get(index),
            Some(DiffHunkEntry::Source(DiffSourceLine {
                kind: DiffLineKind::Delete,
                ..
            }))
        ) {
            index += 1;
        }
        if index == delete_start {
            index += 1;
            continue;
        }
        let insert_start = index;
        while matches!(
            entries.get(index),
            Some(DiffHunkEntry::Source(DiffSourceLine {
                kind: DiffLineKind::Insert,
                ..
            }))
        ) {
            index += 1;
        }
        if index > insert_start {
            clusters.push(ReplacementCluster {
                delete_start,
                delete_end: insert_start,
                insert_start,
                insert_end: index,
            });
        }
    }
    clusters
}

type InlineSegmentMap = HashMap<usize, Vec<(bool, String)>>;

fn owned_inline_segments(
    change: &similar::InlineChange<'_, str>,
    expected: &str,
) -> Option<Vec<(bool, String)>> {
    let mut segments = change
        .iter_strings_lossy()
        .map(|(emphasized, value)| (emphasized, value.into_owned()))
        .collect::<Vec<_>>();
    let last = segments.last_mut()?;
    if let Some(without_newline) = last.1.strip_suffix('\n') {
        last.1 = without_newline.to_owned();
    }
    segments.retain(|(_, value)| !value.is_empty());
    (segments
        .iter()
        .map(|(_, value)| value.as_str())
        .collect::<String>()
        == expected)
        .then_some(segments)
}

fn cluster_inline_segments(
    entries: &[DiffHunkEntry],
    cluster: ReplacementCluster,
    deadline: Instant,
) -> Option<InlineSegmentMap> {
    if Instant::now() >= deadline {
        return None;
    }
    let old_lines = entries[cluster.delete_start..cluster.delete_end]
        .iter()
        .map(|entry| match entry {
            DiffHunkEntry::Source(line) => Some(line.content.as_str()),
            DiffHunkEntry::Metadata(_) => None,
        })
        .collect::<Option<Vec<_>>>()?;
    let new_lines = entries[cluster.insert_start..cluster.insert_end]
        .iter()
        .map(|entry| match entry {
            DiffHunkEntry::Source(line) => Some(line.content.as_str()),
            DiffHunkEntry::Metadata(_) => None,
        })
        .collect::<Option<Vec<_>>>()?;
    let old_text = format!("{}\n", old_lines.join("\n"));
    let new_text = format!("{}\n", new_lines.join("\n"));
    if !content_within_limits(&old_text) || !content_within_limits(&new_text) {
        return None;
    }

    let diff = TextDiff::from_lines(&old_text, &new_text);
    let cooperative_deadline = Some(deadline);
    let mut segments = InlineSegmentMap::new();
    for change in diff
        .ops()
        .iter()
        .flat_map(|op| diff.iter_inline_changes_deadline(op, cooperative_deadline))
    {
        match change.tag() {
            ChangeTag::Delete => {
                let old_index = change.old_index()?;
                let entry_index = cluster.delete_start.checked_add(old_index)?;
                let values = owned_inline_segments(&change, old_lines.get(old_index)?)?;
                if segments.insert(entry_index, values).is_some() {
                    return None;
                }
            }
            ChangeTag::Insert => {
                let new_index = change.new_index()?;
                let entry_index = cluster.insert_start.checked_add(new_index)?;
                let values = owned_inline_segments(&change, new_lines.get(new_index)?)?;
                if segments.insert(entry_index, values).is_some() {
                    return None;
                }
            }
            ChangeTag::Equal => {
                let old_index = change.old_index()?;
                let new_index = change.new_index()?;
                let old_entry = cluster.delete_start.checked_add(old_index)?;
                let new_entry = cluster.insert_start.checked_add(new_index)?;
                let old_values = vec![(false, old_lines.get(old_index)?.to_string())];
                let new_values = vec![(false, new_lines.get(new_index)?.to_string())];
                if segments.insert(old_entry, old_values).is_some()
                    || segments.insert(new_entry, new_values).is_some()
                {
                    return None;
                }
            }
        }
    }
    if Instant::now() >= deadline {
        return None;
    }
    let expected_len = cluster
        .delete_end
        .saturating_sub(cluster.delete_start)
        .saturating_add(cluster.insert_end.saturating_sub(cluster.insert_start));
    let has_emphasized = segments
        .values()
        .flatten()
        .any(|(emphasized, value)| *emphasized && !value.is_empty());
    let has_unchanged = segments.values().flatten().any(|(emphasized, value)| {
        !*emphasized && value.chars().any(|character| !character.is_whitespace())
    });
    (segments.len() == expected_len && has_emphasized && has_unchanged).then_some(segments)
}

fn visible_inline_segments(
    entries: &[DiffHunkEntry],
    entry_budget: usize,
    deadline: Instant,
) -> InlineSegmentMap {
    let visible_end = entry_budget.min(entries.len());
    let mut output = InlineSegmentMap::new();
    for cluster in replacement_clusters(&entries[..visible_end]) {
        if Instant::now() >= deadline {
            break;
        }
        let continues_beyond_budget = cluster.insert_end == visible_end
            && entries.get(visible_end).is_some_and(|entry| {
                matches!(
                    entry,
                    DiffHunkEntry::Source(DiffSourceLine {
                        kind: DiffLineKind::Insert,
                        ..
                    })
                )
            });
        if continues_beyond_budget {
            continue;
        }
        let Some(cluster_segments) = cluster_inline_segments(entries, cluster, deadline) else {
            continue;
        };
        output.extend(cluster_segments);
    }
    output
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct DiffHunk {
    pub(crate) header: String,
    pub(crate) entries: Vec<DiffHunkEntry>,
}

impl DiffHunk {
    pub(crate) fn source_lines(&self) -> impl Iterator<Item = &DiffSourceLine> {
        self.entries.iter().filter_map(|entry| match entry {
            DiffHunkEntry::Source(line) => Some(line),
            DiffHunkEntry::Metadata(_) => None,
        })
    }
}

/// Owns all parsed text so later tasks can transfer it to a background worker.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct ParsedDiff {
    pub(crate) destination_path: Option<String>,
    pub(crate) has_multiple_files: bool,
    pub(crate) has_malformed_hunk: bool,
    pub(crate) raw_fallback: Option<String>,
    pub(crate) prelude: Vec<String>,
    pub(crate) hunks: Vec<DiffHunk>,
    /// Exact parser bytes, including the synthetic `\n` added per source line.
    pub(crate) aggregate_source_bytes: usize,
    pub(crate) aggregate_source_lines: usize,
}

impl ParsedDiff {
    pub(crate) fn is_structurally_valid(&self) -> bool {
        !self.has_malformed_hunk && !self.hunks.is_empty()
    }
}

pub(crate) type RefinedDiffStyles = HashMap<usize, StyledSourceLine>;

/// Worker-facing entry point; callers with a `ParsedDiff` must use this ambiguity guard.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn compute_parsed_diff_file_scoped_styles(
    path: &Path,
    file_text: &str,
    parsed: &ParsedDiff,
    theme: SyntaxTheme,
    color_level: TerminalColorLevel,
) -> Option<RefinedDiffStyles> {
    if parsed.has_multiple_files || !parsed.is_structurally_valid() {
        return None;
    }
    compute_file_scoped_styles(path, file_text, &parsed.hunks, theme, color_level)
}

fn compute_file_scoped_styles(
    path: &Path,
    file_text: &str,
    hunks: &[DiffHunk],
    theme: SyntaxTheme,
    color_level: TerminalColorLevel,
) -> Option<RefinedDiffStyles> {
    compute_file_scoped_styles_with(
        path,
        file_text,
        hunks,
        theme,
        color_level,
        |highlighter, text| highlighter.highlight_line(text),
    )
}

#[cfg_attr(not(test), allow(dead_code))]
fn compute_file_scoped_styles_with(
    path: &Path,
    file_text: &str,
    hunks: &[DiffHunk],
    theme: SyntaxTheme,
    color_level: TerminalColorLevel,
    mut highlight_line: impl FnMut(&mut LineHighlighter, &str) -> Option<StyledSourceLine>,
) -> Option<RefinedDiffStyles> {
    if !content_within_limits(file_text) {
        return None;
    }

    let mut expected = HashMap::new();
    for line in hunks.iter().flat_map(DiffHunk::source_lines) {
        if !matches!(line.kind, DiffLineKind::Context | DiffLineKind::Insert) {
            continue;
        }
        let line_number = line.new_line.filter(|line_number| *line_number > 0)?;
        if let Some(existing) = expected.insert(line_number, line.content.as_str())
            && existing != line.content
        {
            return None;
        }
    }

    if expected.is_empty() {
        return Some(RefinedDiffStyles::new());
    }

    let max_needed = expected.keys().copied().max()?;
    let mut highlighter = highlighter_for_path(path, theme, color_level)?;
    let mut refined = RefinedDiffStyles::with_capacity(expected.len());

    for (line_index, source_line) in file_text.split_inclusive('\n').enumerate() {
        let line_number = line_index + 1;
        if line_number > max_needed {
            break;
        }
        let text = source_line
            .strip_suffix('\n')
            .map_or(source_line, |text| text.strip_suffix('\r').unwrap_or(text));
        let expected_text = expected.get(&line_number);
        if expected_text.is_some_and(|expected_text| *expected_text != text) {
            return None;
        }
        let spans = highlight_line(&mut highlighter, text)?;
        if expected_text.is_some() {
            refined.insert(line_number, spans);
        }
        if line_number == max_needed {
            break;
        }
    }

    (refined.len() == expected.len()).then_some(refined)
}

struct HunkBuilder {
    hunk: DiffHunk,
    old_next: usize,
    new_next: usize,
    old_remaining: usize,
    new_remaining: usize,
    previous_was_source: bool,
}

impl HunkBuilder {
    fn new(
        header: String,
        old_start: usize,
        old_count: usize,
        new_start: usize,
        new_count: usize,
    ) -> Self {
        Self {
            hunk: DiffHunk {
                header,
                entries: Vec::new(),
            },
            old_next: old_start,
            new_next: new_start,
            old_remaining: old_count,
            new_remaining: new_count,
            previous_was_source: false,
        }
    }

    fn is_complete(&self) -> bool {
        self.old_remaining == 0 && self.new_remaining == 0
    }

    fn can_accept(&self, kind: DiffLineKind) -> bool {
        match kind {
            DiffLineKind::Context => self.old_remaining > 0 && self.new_remaining > 0,
            DiffLineKind::Insert => self.new_remaining > 0,
            DiffLineKind::Delete => self.old_remaining > 0,
        }
    }

    fn source_line(&mut self, kind: DiffLineKind, content: String) -> DiffSourceLine {
        self.previous_was_source = true;
        match kind {
            DiffLineKind::Context => {
                let line = DiffSourceLine {
                    kind,
                    old_line: Some(self.old_next),
                    new_line: Some(self.new_next),
                    content,
                };
                self.old_next = self.old_next.saturating_add(1);
                self.new_next = self.new_next.saturating_add(1);
                self.old_remaining = self.old_remaining.saturating_sub(1);
                self.new_remaining = self.new_remaining.saturating_sub(1);
                line
            }
            DiffLineKind::Insert => {
                let line = DiffSourceLine {
                    kind,
                    old_line: None,
                    new_line: Some(self.new_next),
                    content,
                };
                self.new_next = self.new_next.saturating_add(1);
                self.new_remaining = self.new_remaining.saturating_sub(1);
                line
            }
            DiffLineKind::Delete => {
                let line = DiffSourceLine {
                    kind,
                    old_line: Some(self.old_next),
                    new_line: None,
                    content,
                };
                self.old_next = self.old_next.saturating_add(1);
                self.old_remaining = self.old_remaining.saturating_sub(1);
                line
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
struct DiffRange {
    start: usize,
    count: usize,
    end: usize,
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
struct HunkCoordinates {
    old: DiffRange,
    new: DiffRange,
}

enum ParsedHunkHeader {
    NotCandidate,
    Malformed,
    Valid(HunkCoordinates),
}

enum ParserPhase {
    Prelude,
    BetweenSections {
        follows_section: bool,
    },
    PendingNewHeader {
        old_path: Option<String>,
        follows_section: bool,
    },
    AwaitingHunk,
    InSection,
}

impl ParserPhase {
    fn take_pending_new_header(&mut self) -> Option<(Option<String>, bool)> {
        if !matches!(self, Self::PendingNewHeader { .. }) {
            return None;
        }
        let Self::PendingNewHeader {
            old_path,
            follows_section,
        } = std::mem::replace(self, Self::Prelude)
        else {
            unreachable!("checked pending header phase");
        };
        Some((old_path, follows_section))
    }
}

fn is_git_extended_header(line: &str) -> bool {
    [
        "index ",
        "new file mode ",
        "deleted file mode ",
        "old mode ",
        "new mode ",
        "similarity index ",
        "dissimilarity index ",
        "rename from ",
        "rename to ",
        "copy from ",
        "copy to ",
    ]
    .iter()
    .any(|prefix| line.starts_with(prefix))
}

#[derive(Default)]
struct FileSectionState {
    old_path_is_null: bool,
    new_path_is_null: bool,
    previous_old_floor: Option<usize>,
    previous_new_floor: Option<usize>,
    hunk_ranges: HashSet<HunkCoordinates>,
}

impl FileSectionState {
    fn reset(&mut self, old_path_is_null: bool, new_path_is_null: bool) {
        self.old_path_is_null = old_path_is_null;
        self.new_path_is_null = new_path_is_null;
        self.previous_old_floor = None;
        self.previous_new_floor = None;
        self.hunk_ranges.clear();
    }

    fn accepts(&mut self, coordinates: HunkCoordinates) -> bool {
        let Some(old_floor) = coordinates.old.ordering_floor() else {
            return false;
        };
        let Some(new_floor) = coordinates.new.ordering_floor() else {
            return false;
        };
        if (self.old_path_is_null && (coordinates.old.start != 0 || coordinates.old.count != 0))
            || (self.new_path_is_null && (coordinates.new.start != 0 || coordinates.new.count != 0))
            || (self.old_path_is_null && self.new_path_is_null)
            || self
                .previous_old_floor
                .is_some_and(|floor| coordinates.old.start < floor)
            || self
                .previous_new_floor
                .is_some_and(|floor| coordinates.new.start < floor)
            || !self.hunk_ranges.insert(coordinates)
        {
            return false;
        }
        self.previous_old_floor = Some(old_floor);
        self.previous_new_floor = Some(new_floor);
        true
    }
}

impl DiffRange {
    fn ordering_floor(self) -> Option<usize> {
        if self.count == 0 {
            self.start.checked_add(1)
        } else {
            Some(self.end)
        }
    }
}

fn parse_range(token: &str, marker: char) -> Option<DiffRange> {
    let coordinates = token.strip_prefix(marker)?;
    let mut parts = coordinates.split(',');
    let start = parts.next()?.parse().ok()?;
    let count = match parts.next() {
        Some(count) => count.parse().ok()?,
        None => 1,
    };
    if parts.next().is_some() {
        return None;
    }
    if count > 0 && start == 0 {
        return None;
    }
    Some(DiffRange {
        start,
        count,
        end: start.checked_add(count)?,
    })
}

fn parse_hunk_coordinates(header: &str) -> ParsedHunkHeader {
    if !header.starts_with("@@") {
        return ParsedHunkHeader::NotCandidate;
    }
    let parsed = (|| {
        let mut tokens = header.split_whitespace();
        (tokens.next()? == "@@").then_some(())?;
        let old = parse_range(tokens.next()?, '-')?;
        let new = parse_range(tokens.next()?, '+')?;
        (tokens.next()? == "@@").then_some(())?;
        (!(old.count == 0 && new.count == 0)).then_some(HunkCoordinates { old, new })
    })();
    parsed.map_or(ParsedHunkHeader::Malformed, ParsedHunkHeader::Valid)
}

/// One-based start and line count for each side of the hunk.
pub(crate) fn hunk_ranges(header: &str) -> Option<[(usize, usize); 2]> {
    let ParsedHunkHeader::Valid(HunkCoordinates { old, new }) = parse_hunk_coordinates(header)
    else {
        return None;
    };
    Some([(old.start, old.count), (new.start, new.count)])
}

fn parse_header_path(header_value: &str) -> Option<String> {
    let path = header_value
        .split_once('\t')
        .map_or(header_value, |(path, _)| path);
    if path == "/dev/null" {
        return None;
    }
    Some(
        path.strip_prefix("a/")
            .or_else(|| path.strip_prefix("b/"))
            .unwrap_or(path)
            .to_owned(),
    )
}

fn finish_hunk(current: &mut Option<HunkBuilder>, hunks: &mut Vec<DiffHunk>) {
    if let Some(builder) = current.take() {
        hunks.push(builder.hunk);
    }
}

pub(crate) fn parse_unified_diff(diff: &str) -> ParsedDiff {
    let mut parsed = ParsedDiff::default();
    let mut current: Option<HunkBuilder> = None;
    let mut phase = ParserPhase::Prelude;
    let mut section_count = 0usize;
    let mut section = FileSectionState::default();

    for line in diff.lines() {
        let hunk_is_active = current
            .as_ref()
            .is_some_and(|builder| !builder.is_complete());
        if hunk_is_active {
            let source = match line.as_bytes().first() {
                Some(b' ') => Some((DiffLineKind::Context, &line[1..])),
                Some(b'+') => Some((DiffLineKind::Insert, &line[1..])),
                Some(b'-') => Some((DiffLineKind::Delete, &line[1..])),
                _ => None,
            };
            if let Some((kind, content)) = source {
                let builder = current.as_mut().expect("active hunk");
                if builder.can_accept(kind) {
                    let source_line = builder.source_line(kind, content.to_owned());
                    parsed.aggregate_source_bytes = parsed
                        .aggregate_source_bytes
                        .saturating_add(source_line.content.len().saturating_add(1));
                    parsed.aggregate_source_lines = parsed.aggregate_source_lines.saturating_add(1);
                    builder
                        .hunk
                        .entries
                        .push(DiffHunkEntry::Source(source_line));
                } else {
                    parsed.has_malformed_hunk = true;
                    builder
                        .hunk
                        .entries
                        .push(DiffHunkEntry::Metadata(line.to_owned()));
                }
                continue;
            }
        }

        if let Some((old_path, follows_section)) = phase.take_pending_new_header() {
            if let Some(header_value) = line.strip_prefix("+++ ") {
                let new_path = parse_header_path(header_value);
                section_count = section_count.saturating_add(1);
                parsed.has_multiple_files = section_count > 1;
                parsed.destination_path = new_path.clone().or_else(|| old_path.clone());
                section.reset(old_path.is_none(), new_path.is_none());
                if old_path.is_none() && new_path.is_none() {
                    parsed.has_malformed_hunk = true;
                }
                phase = ParserPhase::AwaitingHunk;
                if let Some(builder) = current.as_mut() {
                    builder
                        .hunk
                        .entries
                        .push(DiffHunkEntry::Metadata(line.to_owned()));
                } else {
                    parsed.prelude.push(line.to_owned());
                }
                continue;
            }
            parsed.has_malformed_hunk = true;
            phase = if follows_section {
                ParserPhase::InSection
            } else {
                ParserPhase::Prelude
            };
        }

        let hunk_header = parse_hunk_coordinates(line);
        if let ParsedHunkHeader::Valid(coordinates) = hunk_header
            && !matches!(phase, ParserPhase::BetweenSections { .. })
        {
            if matches!(phase, ParserPhase::Prelude) {
                section_count = section_count.saturating_add(1);
                parsed.has_multiple_files = section_count > 1;
                section.reset(false, false);
                phase = ParserPhase::InSection;
            }
            if section.accepts(coordinates) {
                if hunk_is_active {
                    parsed.has_malformed_hunk = true;
                }
                finish_hunk(&mut current, &mut parsed.hunks);
                current = Some(HunkBuilder::new(
                    line.to_owned(),
                    coordinates.old.start,
                    coordinates.old.count,
                    coordinates.new.start,
                    coordinates.new.count,
                ));
                phase = ParserPhase::InSection;
                continue;
            }
        }
        if matches!(
            hunk_header,
            ParsedHunkHeader::Valid(_) | ParsedHunkHeader::Malformed
        ) {
            parsed.has_malformed_hunk = true;
            if let Some(builder) = current.as_mut() {
                builder
                    .hunk
                    .entries
                    .push(DiffHunkEntry::Metadata(line.to_owned()));
            } else {
                parsed.prelude.push(line.to_owned());
            }
            continue;
        }

        if matches!(phase, ParserPhase::AwaitingHunk) {
            parsed.has_malformed_hunk = true;
