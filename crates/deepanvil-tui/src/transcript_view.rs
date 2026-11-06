#[cfg(test)]
use std::cell::Cell;
use std::{
    cell::RefCell,
    collections::{BTreeSet, VecDeque},
    mem,
    time::{Duration, Instant},
};

use ratatui::layout::HorizontalAlignment;
use ratatui::style::Color;
use ratatui::style::Style;
use ratatui::text::{Line, Span, StyledGrapheme};
use ratatui::widgets::Paragraph;
use unicode_width::UnicodeWidthStr;

use crate::chrome::{GUTTER_CONTINUATION, GUTTER_WIDTH};
use crate::selection::{SelectionPos, TranscriptSelection, slice_row_by_columns};
use crate::terminal_capabilities::TerminalColorLevel;
use crate::theme::Theme;
use crate::transcript_search::{SearchQuery, TranscriptLineIdentity, TranscriptSearchMatch};
use crate::transcript_state::ChatMessage;

const SPINNER_FRAMES: &[&str] = &["⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"];

#[derive(Clone, Copy, Debug)]
struct StyleRun {
    start: usize,
    style: Style,
}

#[derive(Clone, Debug)]
struct CompactWrappedLine {
    text: String,
    row_boundaries: Vec<usize>,
    /// Whitespace the word-wrapper dropped at each row boundary
    /// (`wrap_gaps[i]` sits between row `i` and row `i + 1`). Rendering never
    /// shows it, but clipboard extraction re-inserts it so soft-wrapped prose
    /// copies as "foo bar", not "foobar".
    wrap_gaps: Vec<String>,
    /// Blank columns drawn before every row after the first, so a wrapped
    /// line hangs under its first content column instead of restarting at
    /// the left edge (see `hanging_indent`). Presentation only: `text` never
    /// holds these blanks, so copy, search and selection read the logical
    /// line as written and only shift their screen columns by it.
    continuation_indent: u16,
    style_runs: Vec<StyleRun>,
    alignment: Option<HorizontalAlignment>,
}

impl CompactWrappedLine {
    fn new(alignment: Option<HorizontalAlignment>) -> Self {
        Self {
            text: String::new(),
            row_boundaries: vec![0],
            wrap_gaps: Vec::new(),
            continuation_indent: 0,
            style_runs: Vec::new(),
            alignment,
        }
    }

    fn note_gap(&mut self, symbol: &str) {
        if let Some(last) = self.wrap_gaps.last_mut() {
            last.push_str(symbol);
        }
    }

    fn push_row(&mut self, graphemes: Vec<StyledGrapheme<'_>>) {
        for grapheme in graphemes {
            if self
                .style_runs
                .last()
                .is_none_or(|run| run.style != grapheme.style)
            {
                self.style_runs.push(StyleRun {
                    start: self.text.len(),
                    style: grapheme.style,
                });
            }
            self.text.push_str(grapheme.symbol);
        }
        self.row_boundaries.push(self.text.len());
        self.wrap_gaps.push(String::new());
    }

    fn row_count(&self) -> usize {
        self.row_boundaries.len().saturating_sub(1)
    }

    /// Screen columns before `row`'s text: none on the first row, the hang
    /// on every later one.
    fn row_indent(&self, row: usize) -> usize {
        if row == 0 {
            0
        } else {
            usize::from(self.continuation_indent)
        }
    }

    fn materialize_rows(&self, start: usize, end: usize) -> Vec<Line<'static>> {
        let start = start.min(self.row_count());
        let end = end.min(self.row_count()).max(start);
        (start..end)
            .map(|row| {
                let row_start = self.row_boundaries[row];
                let row_end = self.row_boundaries[row + 1];
                let mut spans = Vec::new();
                if row_start < row_end {
                    let mut run_index = self
                        .style_runs
                        .partition_point(|run| run.start <= row_start)
                        .saturating_sub(1);
                    while let Some(run) = self.style_runs.get(run_index) {
                        let next_start = self
                            .style_runs
                            .get(run_index + 1)
                            .map(|next| next.start)
                            .unwrap_or(self.text.len());
                        let segment_start = row_start.max(run.start);
                        let segment_end = row_end.min(next_start);
                        if segment_start < segment_end {
                            spans.push(Span::styled(
                                self.text[segment_start..segment_end].to_owned(),
                                run.style,
                            ));
                        }
                        if next_start >= row_end {
                            break;
                        }
                        run_index += 1;
                    }
                }
                let indent = self.row_indent(row);
                if indent > 0 {
                    spans.insert(0, Span::raw(" ".repeat(indent)));
                }
                let mut line = Line::from(spans);
                line.alignment = self.alignment;
                line
            })
            .collect()
    }
}

/// `line` wrapped as ratatui's `Paragraph` with `Wrap { trim: false }` would,
/// with no hang — the form the tests compare against ratatui. The one
/// difference: trailing whitespace alone on a row takes one row, not two.
#[cfg(test)]
fn wrap_line_ratatui_compatible(line: &Line<'_>, width: u16) -> CompactWrappedLine {
    wrap_line(line, width, 0)
}

/// A transcript line wrapped with its later rows hung under its first
/// content column.
fn wrap_line_hanging(line: &Line<'_>, width: u16) -> CompactWrappedLine {
    wrap_line(line, width, hanging_indent(line, width))
}

pub(crate) fn wrap_styled_line(line: Line<'static>, width: u16) -> Vec<Line<'static>> {
    if line.width() <= usize::from(width) {
        return vec![line];
    }
    let wrapped = wrap_line(&line, width, 0);
    wrapped.materialize_rows(0, wrapped.row_count())
}

/// Rows `line` takes once the transcript wraps it at `width`, for a renderer
/// that must choose a message's layout before the cache wraps it.
pub(crate) fn wrapped_row_count(line: &Line<'_>, width: usize) -> usize {
    let width = u16::try_from(width).unwrap_or(u16::MAX);
    wrap_line_hanging(line, width).row_count()
}

fn wrap_line(line: &Line<'_>, width: u16, continuation_indent: u16) -> CompactWrappedLine {
    let mut wrapped = CompactWrappedLine::new(line.alignment);
    if width == 0 {
        return wrapped;
    }
    wrapped.continuation_indent = continuation_indent.min(width - 1);
    let continuation_width = width - wrapped.continuation_indent;
    // Room on the row being filled: the full width for the first row, less
    // the hang for every row after it. With no hang this is plain ratatui.
    let mut row_width = width;

    // This mirrors ratatui 0.29's WordWrapper with trim=false. Paragraph's
    // scroll offset is u16, so exceptionally tall logical lines get a compact
    // row index and only visible rows are materialized as ratatui Lines.
    let mut pending_line: Vec<StyledGrapheme<'_>> = Vec::new();
    let mut pending_word: Vec<StyledGrapheme<'_>> = Vec::new();
    let mut pending_whitespace: VecDeque<StyledGrapheme<'_>> = VecDeque::new();
    let mut line_width = 0u16;
    let mut word_width = 0u16;
    let mut whitespace_width = 0u16;
    let mut non_whitespace_previous = false;
    let mut previous_symbol = "";

    let mut graphemes = line.styled_graphemes(Style::default());
    // What was still pending when a hung line's first row ended, fed through
    // the loop again: it was measured against the wider first row.
    let mut replay: VecDeque<StyledGrapheme<'_>> = VecDeque::new();
    while let Some(grapheme) = replay.pop_front().or_else(|| graphemes.next()) {
        let is_whitespace = grapheme_is_whitespace(&grapheme);
        let symbol_width = grapheme.symbol.width() as u16;
        if symbol_width > row_width {
            continue;
        }

        // ratatui breaks only at blanks; text written without them breaks
        // between its wide characters too.
        let word_found = non_whitespace_previous
            && (is_whitespace || breaks_between(previous_symbol, grapheme.symbol));
        let untrimmed_overflow = pending_line.is_empty()
            && word_width
                .saturating_add(whitespace_width)
                .saturating_add(symbol_width)
                > row_width;

        if word_found || untrimmed_overflow {
            pending_line.extend(pending_whitespace.drain(..));
            line_width = line_width.saturating_add(whitespace_width);
            pending_line.append(&mut pending_word);
            line_width = line_width.saturating_add(word_width);
            whitespace_width = 0;
            word_width = 0;
        }

        let line_full = line_width >= row_width;
        // Counting the incoming symbol keeps a wide one from landing in the
        // last free column and overflowing the row; for a one-column symbol
        // this is ratatui's `>= row_width`.
        let pending_word_overflow = symbol_width > 0
            && line_width
                .saturating_add(whitespace_width)
                .saturating_add(word_width)
                .saturating_add(symbol_width)
                > row_width;

        if line_full || pending_word_overflow {
            let mut remaining_width = row_width.saturating_sub(line_width);
            wrapped.push_row(mem::take(&mut pending_line));
            line_width = 0;
            let narrowed = row_width != continuation_width;
            row_width = continuation_width;

            while let Some(grapheme) = pending_whitespace.front() {
                let grapheme_width = grapheme.symbol.width() as u16;
                if grapheme_width > remaining_width {
                    break;
                }
                whitespace_width = whitespace_width.saturating_sub(grapheme_width);
                remaining_width = remaining_width.saturating_sub(grapheme_width);
                if let Some(dropped) = pending_whitespace.pop_front() {
                    wrapped.note_gap(dropped.symbol);
                }
            }

            if is_whitespace && pending_whitespace.is_empty() {
                wrapped.note_gap(grapheme.symbol);
                non_whitespace_previous = false;
                continue;
            }
            if narrowed {
                // A word begun on the first row can be wider than the rows the
                // hang narrows; lay the pending tail out again at their width
                // so it splits there instead of overflowing a row.
                replay.extend(pending_whitespace.drain(..));
                replay.extend(pending_word.drain(..));
                replay.push_back(grapheme);
                whitespace_width = 0;
                word_width = 0;
                non_whitespace_previous = false;
                continue;
            }
        }

        previous_symbol = grapheme.symbol;
        if is_whitespace {
            whitespace_width = whitespace_width.saturating_add(symbol_width);
            pending_whitespace.push_back(grapheme);
        } else {
            word_width = word_width.saturating_add(symbol_width);
            pending_word.push(grapheme);
        }
        non_whitespace_previous = !is_whitespace;
    }

    // ratatui pushes an empty row here before the trailing whitespace's own
    // row, which trimming needs and `trim: false` does not: it gave a line of
    // spaces two rows.
    pending_line.extend(pending_whitespace);
    pending_line.append(&mut pending_word);
    if !pending_line.is_empty() {
        wrapped.push_row(pending_line);
    }
    if wrapped.row_count() == 0 {
        wrapped.push_row(Vec::new());
    }

    wrapped
}

/// Punctuation a line never starts with, and punctuation a line never ends
/// with (kinsoku), in their full- and half-width forms.
const CLOSING_PUNCTUATION: &str = "，。、；：！？）」』】》〉〕｝］”’…,.;:!?)]}";
const OPENING_PUNCTUATION: &str = "（「『【《〈〔｛［“‘([{";

/// Whether a row may end between two adjacent non-blank graphemes. Blanks
/// aside, only a wide character opens a break: CJK is written without
/// blanks and breaks between any two characters, and an emoji breaks from
/// what surrounds it. Closing punctuation stays with the character before
/// it, opening punctuation with the one after it.
fn breaks_between(previous: &str, current: &str) -> bool {
    (previous.width() > 1 || current.width() > 1)
        && !current
            .chars()
            .next()
            .is_some_and(|ch| CLOSING_PUNCTUATION.contains(ch))
        && !previous
            .chars()
            .next_back()
            .is_some_and(|ch| OPENING_PUNCTUATION.contains(ch))
}

fn grapheme_is_whitespace(grapheme: &StyledGrapheme<'_>) -> bool {
    symbol_is_whitespace(grapheme.symbol)
}

fn symbol_is_whitespace(symbol: &str) -> bool {
    const NBSP: &str = "\u{00a0}";
    const ZWSP: &str = "\u{200b}";

    symbol == ZWSP || (symbol.chars().all(char::is_whitespace) && symbol != NBSP)
}

/// Columns a wrapped line's later rows hang at, so they line up under its
/// first content column instead of restarting at the left edge: its leading
/// whitespace plus up to two marker prefixes, each followed by whitespace —
/// a transcript gutter glyph (`●`, `ℹ`, `│`, `✓`…) and then a list bullet or
/// ordered-list number (`•`, `-`, `12.`). Zero for centred or right-aligned
/// lines, and when the hang would take more than half the width, where
/// squeezing the text into a sliver reads worse than not hanging it.
fn hanging_indent(line: &Line<'_>, width: u16) -> u16 {
    if matches!(
        line.alignment,
        Some(HorizontalAlignment::Center | HorizontalAlignment::Right)
    ) {
        return 0;
    }
    // Only the prefix matters, and a prefix of 64 graphemes is already past
    // the half-width cap on any real terminal.
    let symbols = line
        .styled_graphemes(Style::default())
        .map(|grapheme| grapheme.symbol)
        .take(64)
        .collect::<Vec<_>>();
    let is_space = |index: usize| {
        symbols
            .get(index)
            .is_some_and(|symbol| symbol_is_whitespace(symbol))
    };
    let mut index = 0;
    let mut markers = 0;
    loop {
        while is_space(index) {
            index += 1;
        }
        if markers == 2 {
            break;
        }
        let digits = symbols
            .get(index..)
            .unwrap_or_default()
            .iter()
            .take_while(|symbol| symbol.len() == 1 && symbol.as_bytes()[0].is_ascii_digit())
            .count();
        let marker_end = if digits > 0 {
            symbols
                .get(index + digits)
                .is_some_and(|symbol| *symbol == "." || *symbol == ")")
                .then_some(index + digits + 1)
        } else {
            symbols
                .get(index)
                .is_some_and(|symbol| is_marker_symbol(symbol))
                .then_some(index + 1)
        };
        match marker_end {
            Some(end) if is_space(end) => {
                index = end;
                markers += 1;
            }
            _ => break,
        }
    }
    let columns = symbols[..index]
        .iter()
        .map(|symbol| symbol.width())
        .sum::<usize>();
    let columns = u16::try_from(columns).unwrap_or(u16::MAX);
    if columns.saturating_mul(2) > width {
        0
    } else {
        columns
    }
}

/// Whether a prefix grapheme reads as a glyph rather than the start of a
/// word. The Letterlike Symbols block counts as glyphs although Unicode
/// files most of it as letters: `ℹ` opens every system notice.
fn is_marker_symbol(symbol: &str) -> bool {
    symbol
        .chars()
        .all(|ch| !ch.is_alphanumeric() || ('\u{2100}'..='\u{214f}').contains(&ch))
}

pub(crate) fn viewport_paragraph(lines: Vec<Line<'static>>) -> Paragraph<'static> {
    Paragraph::new(lines)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ThemeIdentity {
    border: Color,
    text: Color,
    muted: Color,
    user: Color,
    success: Color,
    warning: Color,
    error: Color,
    approval: Color,
    diff_add: Color,
    diff_remove: Color,
    markdown_h1: Color,
    markdown_h2: Color,
    markdown_h3: Color,
    markdown_inline_code: Color,
    color_level: TerminalColorLevel,
}

impl From<&Theme> for ThemeIdentity {
    fn from(theme: &Theme) -> Self {
        Self {
            border: theme.border,
            text: theme.text,
            muted: theme.muted,
            user: theme.user,
            success: theme.success,
            warning: theme.warning,
            error: theme.error,
            approval: theme.approval,
            diff_add: theme.diff_add,
            diff_remove: theme.diff_remove,
            markdown_h1: theme.markdown_h1,
            markdown_h2: theme.markdown_h2,
            markdown_h3: theme.markdown_h3,
            markdown_inline_code: theme.markdown_inline_code,
            color_level: theme.color_level,
        }
    }
}

#[derive(Clone, Debug)]
struct CachedMessage {
    search_generation: u64,
    revision: u64,
    width: usize,
    theme: ThemeIdentity,
    syntax_theme_revision: u64,
    force_expand: bool,
    spinner_phase: Option<u8>,
    wrapped_lines: Vec<CompactWrappedLine>,
    line_cumulative_heights: Vec<usize>,
    visual_height: usize,
}

struct SearchableLogicalLine {
    text: String,
    boundaries: Vec<(usize, SelectionPos)>,
}

#[derive(Clone, Debug)]
struct CachedSearchEntry {
    generation: u64,
    matches: Vec<TranscriptSearchMatch>,
}

#[derive(Debug, Default)]
struct TranscriptSearchIndex {
    query: Option<SearchQuery>,
    entries: Vec<Option<CachedSearchEntry>>,
}

#[derive(Clone, Copy, Debug)]
struct ReflowWindow {
    first_retained_message: usize,
    requested_scroll: usize,
    visible_height: usize,
}

#[derive(Clone, Copy, Debug)]
struct ReflowAnchor {
    message_index: usize,
    row_within_message: usize,
}

#[derive(Debug)]
struct ReflowSchedule {
    generation: u64,
    pending_indices: BTreeSet<usize>,
    anchor: Option<ReflowAnchor>,
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct TranscriptPrepareOutcome {
    pub(crate) adjusted_scroll: Option<usize>,
}

impl CachedMessage {
    fn matches(
        &self,
        revision: u64,
        width: usize,
        theme: ThemeIdentity,
        syntax_theme_revision: u64,
        force_expand: bool,
        spinner_phase: Option<u8>,
    ) -> bool {
        self.revision == revision
            && self.width == width
            && self.theme == theme
            && self.syntax_theme_revision == syntax_theme_revision
            && self.force_expand == force_expand
            && self.spinner_phase == spinner_phase
    }

    fn patch_spinner(
        &mut self,
        revision: u64,
        width: usize,
        theme: ThemeIdentity,
        syntax_theme_revision: u64,
        force_expand: bool,
        spinner_phase: Option<u8>,
    ) -> bool {
        let Some(spinner_phase) = spinner_phase else {
            return false;
        };
        if self.revision != revision
            || self.width != width
            || self.theme != theme
            || self.syntax_theme_revision != syntax_theme_revision
            || self.force_expand != force_expand
            || self.spinner_phase.is_none()
            || self.spinner_phase == Some(spinner_phase)
        {
            return false;
        }

        let Some(content) = self.wrapped_lines.first_mut().map(|line| &mut line.text) else {
            return false;
        };
        // Tool-call rows open with `GUTTER_CONTINUATION` (see `append_message_lines`'s
        // `ToolCall` arm) immediately followed by the spinner glyph, so the glyph always
        // starts at byte offset `GUTTER_WIDTH`.
        let Some(old_icon) = content
            .get(GUTTER_WIDTH..)
            .and_then(|rest| rest.chars().next())
        else {
            return false;
        };
        let icon_end = GUTTER_WIDTH + old_icon.len_utf8();
        if content.get(..GUTTER_WIDTH) != Some(GUTTER_CONTINUATION)
            || !SPINNER_FRAMES.contains(&content.get(GUTTER_WIDTH..icon_end).unwrap_or_default())
        {
            return false;
        }
        content.replace_range(
            GUTTER_WIDTH..icon_end,
            SPINNER_FRAMES[spinner_phase as usize % SPINNER_FRAMES.len()],
        );
        self.spinner_phase = Some(spinner_phase);
        true
    }
}

#[derive(Debug, Default)]
pub(crate) struct TranscriptRenderCache {
    entries: Vec<Option<CachedMessage>>,
    cumulative_heights: Vec<usize>,
    dirty_indices: BTreeSet<usize>,
    spinner_indices: BTreeSet<usize>,
    prepared_width: Option<usize>,
    prepared_theme: Option<ThemeIdentity>,
    prepared_syntax_theme_revision: Option<u64>,
    prepared_force_expand: Option<bool>,
    prepared_spinner_phase: Option<u8>,
    content_generation: u64,
    next_search_generation: u64,
    search_index: RefCell<TranscriptSearchIndex>,
    reflow_generation: u64,
    reflow_schedule: Option<ReflowSchedule>,
    #[cfg(test)]
    last_prepare_visited: usize,
    #[cfg(test)]
    last_search_lines_visited: Cell<usize>,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct TranscriptRenderContext<'a> {
    width: usize,
    theme: &'a Theme,
    syntax_theme_revision: u64,
    tick: u64,
    force_expand: bool,
    reflow_window: Option<ReflowWindow>,
    reflow_entry_budget: Option<usize>,
}

impl<'a> TranscriptRenderContext<'a> {
    pub(crate) fn new(theme: &'a Theme, width: usize, tick: u64, force_expand: bool) -> Self {
        Self {
            width,
            theme,
            syntax_theme_revision: theme.syntax_theme_revision,
            tick,
            force_expand,
            reflow_window: None,
            reflow_entry_budget: None,
        }
    }

    pub(crate) fn with_reflow_window(
        mut self,
        first_retained_message: usize,
        requested_scroll: usize,
        visible_height: usize,
    ) -> Self {
        self.reflow_window = Some(ReflowWindow {
            first_retained_message,
            requested_scroll,
            visible_height,
        });
        self
    }

    #[cfg(test)]
    fn with_reflow_entry_budget(mut self, entry_budget: usize) -> Self {
        self.reflow_entry_budget = Some(entry_budget);
        self
    }

    #[cfg(test)]
    fn with_syntax_theme_revision(mut self, syntax_theme_revision: u64) -> Self {
        self.syntax_theme_revision = syntax_theme_revision;
        self
    }
}

#[derive(Debug, Default)]
pub(crate) struct TranscriptViewport {
    pub lines: Vec<Line<'static>>,
    pub total_height: usize,
    pub scroll_offset: usize,
    /// Absolute visual row (cache space) of the first rendered line; anchors
    /// screen coordinates to content space for mouse selection.
    pub base_row: usize,
    #[cfg(test)]
    pub first_message: usize,
    #[cfg(test)]
    pub last_message: usize,
    #[cfg(test)]
    pub rendered_message_count: usize,
}

impl TranscriptRenderCache {
    /// Finds the message and intra-message line at an absolute visual row.
    pub(crate) fn row_anchor(&self, row: usize) -> Option<(usize, usize)> {
        if row >= *self.cumulative_heights.last()? {
            return None;
        }
        let index = self
            .cumulative_heights
            .partition_point(|height| *height <= row)
            - 1;
        Some((index, row - self.cumulative_heights[index]))
    }

    pub(crate) fn message_row_range(&self, message_index: usize) -> Option<std::ops::Range<usize>> {
        let start = *self.cumulative_heights.get(message_index)?;
        let end = *self
            .cumulative_heights
            .get(message_index.saturating_add(1))?;
        Some(start..end)
    }

    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    #[cfg(test)]
    pub fn populated_len(&self) -> usize {
        self.entries.iter().filter(|entry| entry.is_some()).count()
    }

    #[cfg(test)]
    fn oversized_storage_segments(&self, message_index: usize, line_index: usize) -> usize {
        self.entries
            .get(message_index)
            .and_then(Option::as_ref)
            .and_then(|entry| entry.wrapped_lines.get(line_index))
            .map(|line| line.style_runs.len())
            .unwrap_or_default()
    }

    #[cfg(test)]
    pub(crate) fn last_prepare_visited(&self) -> usize {
        self.last_prepare_visited
    }

    #[cfg(test)]
    pub(crate) fn last_search_lines_visited(&self) -> usize {
        self.last_search_lines_visited.get()
    }

    pub fn clear(&mut self) {
        let next_generation = next_generation(self.content_generation);
        *self = Self {
            content_generation: next_generation,
            ..Self::default()
        };
    }

    pub(crate) fn content_generation(&self) -> u64 {
        self.content_generation
    }

    fn bump_content_generation(&mut self) {
        self.content_generation = next_generation(self.content_generation);
    }

    pub(crate) fn search(
        &self,
        first_retained_message: usize,
        query: &SearchQuery,
    ) -> Vec<TranscriptSearchMatch> {
        #[cfg(test)]
        self.last_search_lines_visited.set(0);
        if query.is_empty() {
            return Vec::new();
        }
        let mut search_index = self.search_index.borrow_mut();
        if search_index.query.as_ref() != Some(query) {
            search_index.query = Some(query.clone());
            search_index.entries.clear();
        }
        search_index
            .entries
            .resize_with(self.entries.len(), || None);

        let mut matches = Vec::new();
        for message_index in first_retained_message.min(self.entries.len())..self.entries.len() {
            let Some(cached) = self.entries[message_index].as_ref() else {
                search_index.entries[message_index] = None;
                continue;
            };
            let needs_scan = search_index.entries[message_index]
                .as_ref()
                .is_none_or(|entry| entry.generation != cached.search_generation);
            if needs_scan {
                let mut entry_matches = Vec::new();
                for (line_index, wrapped) in cached.wrapped_lines.iter().enumerate() {
                    #[cfg(test)]
                    self.last_search_lines_visited
                        .set(self.last_search_lines_visited.get() + 1);
                    let line_start = cached
                        .line_cumulative_heights
                        .get(line_index)
                        .copied()
                        .unwrap_or_default();
                    let searchable = searchable_logical_line(
                        wrapped,
                        line_start,
                        line_index == 0 && cached.spinner_phase.is_some(),
                    );
                    for byte_range in query.find_ranges(&searchable.text) {
                        let Ok(start_index) = searchable
                            .boundaries
                            .binary_search_by_key(&byte_range.start, |(byte, _)| *byte)
                        else {
                            continue;
                        };
                        let Ok(end_index) = searchable
                            .boundaries
                            .binary_search_by_key(&byte_range.end, |(byte, _)| *byte)
                        else {
                            continue;
                        };
                        entry_matches.push(TranscriptSearchMatch::new(
                            searchable.boundaries[start_index].1,
                            searchable.boundaries[end_index].1,
                            TranscriptLineIdentity {
                                message_revision: cached.revision,
                                line_index,
                            },
                            byte_range,
                        ));
                    }
                }
                search_index.entries[message_index] = Some(CachedSearchEntry {
                    generation: cached.search_generation,
                    matches: entry_matches,
                });
            }

            let message_start = self
                .cumulative_heights
                .get(message_index)
                .copied()
                .unwrap_or_default();
            if let Some(entry) = search_index.entries[message_index].as_ref() {
                for found in &entry.matches {
                    let mut found = found.clone();
                    found.start.row = found.start.row.saturating_add(message_start);
                    found.end.row = found.end.row.saturating_add(message_start);
                    matches.push(found);
                }
            }
        }
        matches
    }

    pub(crate) fn reveal_offset(
        &self,
        first_retained_message: usize,
        current_offset: usize,
        visible_height: usize,
        found: &TranscriptSearchMatch,
    ) -> usize {
        let live_start = first_retained_message.min(self.entries.len());
        let base_height = self
            .cumulative_heights
            .get(live_start)
            .copied()
            .unwrap_or_default();
        let absolute_total = self.cumulative_heights.last().copied().unwrap_or_default();
        let total_height = absolute_total.saturating_sub(base_height);
        let max_scroll = total_height.saturating_sub(visible_height);
        let current = current_offset.min(max_scroll);
        if visible_height == 0 {
            return current;
        }

        let visible_start = base_height.saturating_add(current);
        let visible_end = visible_start.saturating_add(visible_height);
        let match_start = found.start.row;
        let match_end = found.last_covered_row();
        let target = if match_start < visible_start {
            match_start.saturating_sub(base_height)
        } else if match_end >= visible_end {
            match_end
                .saturating_add(1)
                .saturating_sub(visible_height)
                .saturating_sub(base_height)
        } else {
            current
        };
        target.min(max_scroll)
    }

    pub fn reconcile_len(&mut self, len: usize) {
        if self.entries.len() == len {
            return;
        }
        if len < self.entries.len() {
            self.entries.truncate(len);
            self.dirty_indices.retain(|index| *index < len);
            self.spinner_indices.retain(|index| *index < len);
            self.reset_reflow_after_structural_change();
            self.rebuild_cumulative_heights();
            return;
        }
        if self.cumulative_heights.is_empty() {
            self.cumulative_heights.push(0);
        }
        while self.entries.len() < len {
            let index = self.entries.len();
            self.entries.push(None);
            self.dirty_indices.insert(index);
            self.cumulative_heights
                .push(self.cumulative_heights.last().copied().unwrap_or_default());
        }
    }

    pub fn truncate(&mut self, len: usize) {
        let changed = len < self.entries.len();
        self.entries.truncate(len);
        self.dirty_indices.retain(|index| *index < len);
        self.spinner_indices.retain(|index| *index < len);
        if changed {
            self.reset_reflow_after_structural_change();
        }
        self.rebuild_cumulative_heights();
        if changed {
            self.bump_content_generation();
        }
    }

    pub(crate) fn insert_rows(&mut self, at: usize, count: usize) {
        let shift = |index| if index >= at { index + count } else { index };
        self.dirty_indices = self.dirty_indices.iter().copied().map(shift).collect();
        self.spinner_indices = self.spinner_indices.iter().copied().map(shift).collect();
        let successor = at + count;
        self.entries
            .splice(at..at, std::iter::repeat_with(|| None).take(count));
        self.dirty_indices.extend(at..successor);
        if let Some(entry) = self.entries.get_mut(successor) {
            // A different preceding row can change the separator and role glyph.
            *entry = None;
            self.dirty_indices.insert(successor);
        }
        self.reset_reflow_after_structural_change();
        self.rebuild_cumulative_heights();
        self.bump_content_generation();
    }

    pub fn retain(&mut self, keep: &[bool]) {
        let original_len = self.entries.len();
        let old_entries = mem::take(&mut self.entries);
        let old_dirty = mem::take(&mut self.dirty_indices);
        let old_spinners = mem::take(&mut self.spinner_indices);
        self.entries.reserve(old_entries.len().min(keep.len()));

        let mut predecessor_dropped = false;
        for (old_index, entry) in old_entries.into_iter().enumerate() {
            if !keep.get(old_index).copied().unwrap_or(false) {
                predecessor_dropped = true;
                continue;
            }
            let new_index = self.entries.len();
            // A message's leading blank row and (for `AssistantChunk`) its
            // role glyph are decided from whichever message immediately
            // precedes it (see `leading_blank`/`first_of_turn` in `ui.rs`).
            // If that predecessor was just dropped, this survivor's cached
            // lines can be stale even though nothing about the message
            // itself changed — `revision`/`width`/`theme` all still match,
            // so `prepare_entry`'s cache check alone would keep the stale
            // render. Treat it like an unbuilt entry so it is rebuilt
            // against its new (current) predecessor.
            let entry = if mem::take(&mut predecessor_dropped) {
                None
            } else {
                entry
            };
            if old_dirty.contains(&old_index) || entry.is_none() {
                self.dirty_indices.insert(new_index);
            }
            if old_spinners.contains(&old_index) {
                self.spinner_indices.insert(new_index);
            }
            self.entries.push(entry);
        }
        if self.entries.len() != original_len {
            self.reset_reflow_after_structural_change();
        }
        self.rebuild_cumulative_heights();
        if self.entries.len() != original_len {
            self.bump_content_generation();
        }
    }

    pub fn invalidate(&mut self, index: usize) {
        if index < self.entries.len() {
            self.dirty_indices.insert(index);
        }
    }

    pub fn prepare<F>(
        &mut self,
        messages: &[ChatMessage],
        revisions: &[u64],
        context: TranscriptRenderContext<'_>,
        mut build_message: F,
    ) -> TranscriptPrepareOutcome
    where
        F: FnMut(usize, &ChatMessage, &Theme, usize, u64, bool) -> Vec<Line<'static>>,
    {
        let TranscriptRenderContext {
            width,
            theme,
            syntax_theme_revision,
            tick,
            force_expand,
            reflow_window,
            reflow_entry_budget,
        } = context;
        let width = width.max(1);
        let theme_identity = ThemeIdentity::from(theme);
        self.reconcile_len(messages.len());
        let layout_changed = self.prepared_width != Some(width)
            || self.prepared_theme != Some(theme_identity)
            || self.prepared_syntax_theme_revision != Some(syntax_theme_revision)
            || self.prepared_force_expand != Some(force_expand);
        if layout_changed {
            let can_schedule = self.prepared_width.is_some()
                && self.entries.iter().any(Option::is_some)
                && reflow_window.is_some();
            if can_schedule {
                self.reflow_generation = next_generation(self.reflow_generation);
                self.reflow_schedule = Some(ReflowSchedule {
                    generation: self.reflow_generation,
                    pending_indices: (0..messages.len()).collect(),
                    anchor: reflow_window.and_then(|window| self.reflow_anchor(window)),
                });
            } else {
                self.dirty_indices.extend(0..messages.len());
                self.reflow_schedule = None;
            }
            self.prepared_width = Some(width);
            self.prepared_theme = Some(theme_identity);
            self.prepared_syntax_theme_revision = Some(syntax_theme_revision);
            self.prepared_force_expand = Some(force_expand);
        }
        let spinner_phase = ((tick / 2) % 10) as u8;
        if self.prepared_spinner_phase != Some(spinner_phase) {
            self.dirty_indices
                .extend(self.spinner_indices.iter().copied());
            self.prepared_spinner_phase = Some(spinner_phase);
        }
        let mut immediate_indices = mem::take(&mut self.dirty_indices);
        if let (Some(schedule), Some(window)) = (&self.reflow_schedule, reflow_window) {
            debug_assert_eq!(schedule.generation, self.reflow_generation);
            let visible = self.visible_message_range(window);
            immediate_indices.extend(
                schedule
                    .pending_indices
                    .range(visible.0..visible.1)
                    .copied(),
            );
        }
        let mut first_height_change: Option<usize> = None;
        let mut rebuilt_any = false;
        #[cfg(test)]
        {
            self.last_prepare_visited = 0;
        }

        for index in immediate_indices {
            let (height_changed, rebuilt) = self.prepare_entry(
                index,
                messages,
                revisions,
                theme,
                width,
                syntax_theme_revision,
                tick,
                force_expand,
                theme_identity,
                &mut build_message,
            );
            if height_changed {
                first_height_change = Some(
                    first_height_change
                        .map(|earliest| earliest.min(index))
                        .unwrap_or(index),
                );
            }
            rebuilt_any |= rebuilt;
            if let Some(schedule) = &mut self.reflow_schedule {
                schedule.pending_indices.remove(&index);
            }
        }

        const DEFAULT_REFLOW_ENTRY_BUDGET: usize = 64;
        let reflow_started = Instant::now();
        let reflow_entry_budget = reflow_entry_budget.unwrap_or(DEFAULT_REFLOW_ENTRY_BUDGET);
        let mut budgeted_entries = 0usize;
        loop {
            if budgeted_entries >= reflow_entry_budget
                || (budgeted_entries > 0 && reflow_started.elapsed() >= Duration::from_millis(5))
            {
                break;
            }
            let Some(index) = self
                .reflow_schedule
                .as_ref()
                .and_then(|schedule| schedule.pending_indices.first().copied())
            else {
                break;
            };
            let (height_changed, rebuilt) = self.prepare_entry(
                index,
                messages,
                revisions,
                theme,
                width,
                syntax_theme_revision,
                tick,
                force_expand,
                theme_identity,
                &mut build_message,
            );
            if height_changed {
                first_height_change = Some(
                    first_height_change
                        .map(|earliest| earliest.min(index))
                        .unwrap_or(index),
                );
            }
            rebuilt_any |= rebuilt;
            budgeted_entries += 1;
            if let Some(schedule) = &mut self.reflow_schedule {
                schedule.pending_indices.remove(&index);
            }
        }

        if self.cumulative_heights.len() != self.entries.len() + 1 {
            first_height_change = Some(0);
        }
        if let Some(index) = first_height_change {
            self.rebuild_cumulative_heights_from(index);
        }
        if rebuilt_any {
            self.bump_content_generation();
        }
        let adjusted_scroll = self
            .reflow_schedule
            .as_ref()
            .and_then(|schedule| schedule.anchor)
            .and_then(|anchor| reflow_window.map(|window| self.scroll_for_anchor(window, anchor)));
        if self
            .reflow_schedule
            .as_ref()
            .is_some_and(|schedule| schedule.pending_indices.is_empty())
        {
            self.reflow_schedule = None;
        }
        TranscriptPrepareOutcome { adjusted_scroll }
    }

    #[allow(clippy::too_many_arguments)]
    fn prepare_entry<F>(
        &mut self,
        index: usize,
        messages: &[ChatMessage],
        revisions: &[u64],
        theme: &Theme,
        width: usize,
        syntax_theme_revision: u64,
        tick: u64,
        force_expand: bool,
        theme_identity: ThemeIdentity,
        build_message: &mut F,
    ) -> (bool, bool)
    where
        F: FnMut(usize, &ChatMessage, &Theme, usize, u64, bool) -> Vec<Line<'static>>,
    {
        let Some(message) = messages.get(index) else {
            return (false, false);
        };
        #[cfg(test)]
        {
            self.last_prepare_visited += 1;
        }
        let revision = revisions.get(index).copied().unwrap_or_default();
        let spinner_phase = message_spinner_phase(message, tick);
        if self.entries[index].as_mut().is_some_and(|cached| {
            cached.patch_spinner(
                revision,
                width,
                theme_identity,
                syntax_theme_revision,
                force_expand,
                spinner_phase,
            )
        }) {
            return (false, false);
        }
        if self.entries[index].as_ref().is_some_and(|cached| {
            cached.matches(
                revision,
                width,
                theme_identity,
                syntax_theme_revision,
                force_expand,
                spinner_phase,
            )
        }) {
            return (false, false);
        }

        let lines = build_message(index, message, theme, width, tick, force_expand);
        let ratatui_width = width.min(u16::MAX as usize) as u16;
        let wrapped_lines = lines
            .iter()
            .map(|line| wrap_line_hanging(line, ratatui_width))
            .collect::<Vec<_>>();
        let mut line_cumulative_heights: Vec<usize> = Vec::with_capacity(wrapped_lines.len() + 1);
        line_cumulative_heights.push(0);
        for line in &wrapped_lines {
            let next = line_cumulative_heights
                .last()
                .copied()
                .unwrap_or_default()
                .saturating_add(line.row_count());
            line_cumulative_heights.push(next);
        }
        let visual_height = line_cumulative_heights.last().copied().unwrap_or_default();
        if spinner_phase.is_some() {
            self.spinner_indices.insert(index);
        } else {
            self.spinner_indices.remove(&index);
        }
        let height_changed = self.entries[index]
            .as_ref()
            .is_none_or(|cached| cached.visual_height != visual_height);
        self.next_search_generation = next_generation(self.next_search_generation);
        self.entries[index] = Some(CachedMessage {
            search_generation: self.next_search_generation,
            revision,
            width,
            theme: theme_identity,
            syntax_theme_revision,
            force_expand,
            spinner_phase,
            wrapped_lines,
            line_cumulative_heights,
            visual_height,
        });
        (height_changed, true)
    }

    fn visible_message_range(&self, window: ReflowWindow) -> (usize, usize) {
        let message_count = self.entries.len();
        let live_start = window.first_retained_message.min(message_count);
        if live_start == message_count || window.visible_height == 0 {
            return (live_start, live_start);
        }
        let base_height = self
            .cumulative_heights
            .get(live_start)
            .copied()
            .unwrap_or_default();
        let absolute_total = self.cumulative_heights.last().copied().unwrap_or_default();
        let total_height = absolute_total.saturating_sub(base_height);
        let scroll_offset = window
            .requested_scroll
            .min(total_height.saturating_sub(window.visible_height));
        let absolute_scroll = base_height.saturating_add(scroll_offset);
        let absolute_end = absolute_scroll
            .saturating_add(window.visible_height)
            .min(absolute_total);
        let first_visible = self.cumulative_heights[..message_count]
            .partition_point(|height| *height <= absolute_scroll)
            .saturating_sub(1)
            .max(live_start)
            .min(message_count - 1);
        let last_visible = self.cumulative_heights[..message_count]
            .partition_point(|height| *height < absolute_end)
            .max(first_visible + 1)
            .min(message_count);
        (first_visible, last_visible)
    }

    fn reflow_anchor(&self, window: ReflowWindow) -> Option<ReflowAnchor> {
        if window.requested_scroll == usize::MAX {
            return None;
        }
        let (message_index, _) = self.visible_message_range(window);
        let cached = self.entries.get(message_index)?.as_ref()?;
        let live_start = window.first_retained_message.min(self.entries.len());
        let base_height = self
            .cumulative_heights
            .get(live_start)
            .copied()
            .unwrap_or_default();
        let absolute_total = self.cumulative_heights.last().copied().unwrap_or_default();
        let total_height = absolute_total.saturating_sub(base_height);
        let scroll_offset = window
            .requested_scroll
            .min(total_height.saturating_sub(window.visible_height));
        let absolute_scroll = base_height.saturating_add(scroll_offset);
        Some(ReflowAnchor {
            message_index,
            row_within_message: absolute_scroll
                .saturating_sub(self.cumulative_heights[message_index])
                .min(cached.visual_height.saturating_sub(1)),
        })
    }

    fn scroll_for_anchor(&self, window: ReflowWindow, anchor: ReflowAnchor) -> usize {
        let live_start = window.first_retained_message.min(self.entries.len());
        let base_height = self
            .cumulative_heights
            .get(live_start)
            .copied()
            .unwrap_or_default();
        let message_start = self
            .cumulative_heights
            .get(anchor.message_index)
            .copied()
            .unwrap_or(base_height);
        let row_within = self
            .entries
            .get(anchor.message_index)
            .and_then(Option::as_ref)
            .map(|cached| {
                anchor
                    .row_within_message
                    .min(cached.visual_height.saturating_sub(1))
            })
            .unwrap_or_default();
        message_start
            .saturating_add(row_within)
            .saturating_sub(base_height)
    }

    #[cfg(test)]
    fn reflow_pending_for_test(&self) -> bool {
        self.reflow_schedule
            .as_ref()
            .is_some_and(|schedule| !schedule.pending_indices.is_empty())
    }

    fn reset_reflow_after_structural_change(&mut self) {
        if let Some(schedule) = &mut self.reflow_schedule {
            schedule.pending_indices = (0..self.entries.len()).collect();
            schedule.anchor = None;
        }
    }

    pub fn viewport(
        &self,
        first_retained_message: usize,
        requested_scroll: usize,
        visible_height: usize,
    ) -> TranscriptViewport {
        let message_count = self.entries.len();
        let live_start = first_retained_message.min(message_count);
        let base_height = self
            .cumulative_heights
            .get(live_start)
            .copied()
            .unwrap_or_default();
        let absolute_total = self.cumulative_heights.last().copied().unwrap_or_default();
        let total_height = absolute_total.saturating_sub(base_height);
        let max_scroll = total_height.saturating_sub(visible_height);
        let scroll_offset = requested_scroll.min(max_scroll);
        if live_start == message_count || visible_height == 0 {
            return TranscriptViewport {
                total_height,
                scroll_offset,
                base_row: base_height.saturating_add(scroll_offset),
                #[cfg(test)]
                first_message: live_start,
                #[cfg(test)]
                last_message: live_start,
                ..TranscriptViewport::default()
            };
        }

        let absolute_scroll = base_height.saturating_add(scroll_offset);
        let absolute_end = absolute_scroll
            .saturating_add(visible_height)
            .min(absolute_total);
        let first_visible = self.cumulative_heights[..message_count]
            .partition_point(|height| *height <= absolute_scroll)
            .saturating_sub(1)
            .max(live_start)
            .min(message_count - 1);
        let last_visible = self.cumulative_heights[..message_count]
            .partition_point(|height| *height < absolute_end)
            .max(first_visible + 1)
            .min(message_count);

        let first_message = first_visible;
        let last_message = last_visible;
        let mut lines = Vec::new();
        for message_index in first_message..last_message {
            let Some(cached) = self.entries[message_index].as_ref() else {
                continue;
            };
            if cached.wrapped_lines.is_empty() {
                continue;
            }

            let message_start = self
                .cumulative_heights
                .get(message_index)
                .copied()
                .unwrap_or_default();
            let relative_start = absolute_scroll
                .saturating_sub(message_start)
                .min(cached.visual_height);
            let relative_end = absolute_end
                .saturating_sub(message_start)
                .min(cached.visual_height);
            if relative_start >= relative_end {
                continue;
            }

            let line_count = cached.wrapped_lines.len();
            let first_line = cached.line_cumulative_heights[..line_count]
                .partition_point(|height| *height <= relative_start)
                .saturating_sub(1)
                .min(line_count - 1);
            let last_line = cached.line_cumulative_heights[..line_count]
                .partition_point(|height| *height < relative_end)
                .max(first_line + 1)
                .min(line_count);

            for line_index in first_line..last_line {
                let line_start = cached.line_cumulative_heights[line_index];
                let line_end = cached.line_cumulative_heights[line_index + 1];
                let line_height = line_end.saturating_sub(line_start);
                let visual_start = relative_start.saturating_sub(line_start).min(line_height);
                let visual_end = relative_end.saturating_sub(line_start).min(line_height);
                if visual_start >= visual_end {
                    continue;
                }

                let visual_line = &cached.wrapped_lines[line_index];
                let visual_start = visual_start.min(visual_line.row_count());
                let visual_end = visual_end.min(visual_line.row_count());
                lines.extend(visual_line.materialize_rows(visual_start, visual_end));
            }
        }

        TranscriptViewport {
            lines,
            total_height,
            scroll_offset,
            base_row: absolute_scroll,
            #[cfg(test)]
            first_message,
            #[cfg(test)]
            last_message,
            #[cfg(test)]
            rendered_message_count: last_message.saturating_sub(first_message),
        }
    }

    /// Resolve an absolute visual row to its message, wrapped line, and row
    /// index within that line. `None` past the end of the transcript.
    fn locate_row(&self, row: usize) -> Option<(usize, usize, usize)> {
        let message_count = self.entries.len();
        let total_rows = self.cumulative_heights.last().copied().unwrap_or_default();
        if message_count == 0 || row >= total_rows {
            return None;
        }
        let message_index = self.cumulative_heights[..message_count]
            .partition_point(|height| *height <= row)
            .saturating_sub(1);
        let cached = self.entries.get(message_index).and_then(Option::as_ref)?;
        let relative = row - self.cumulative_heights[message_index];
        let line_count = cached.wrapped_lines.len();
        if line_count == 0 || relative >= cached.visual_height {
            return None;
        }
        let line_index = cached.line_cumulative_heights[..line_count]
            .partition_point(|height| *height <= relative)
            .saturating_sub(1);
        let row_within = relative - cached.line_cumulative_heights[line_index];
        if row_within >= cached.wrapped_lines[line_index].row_count() {
            return None;
        }
        Some((message_index, line_index, row_within))
    }

    /// Text of absolute row `row` as the transcript holds it (a continuation
    /// row's hang excluded), or `None` past the last row.
    pub(crate) fn row_text_at(&self, row: usize) -> Option<&str> {
        let (message_index, line_index, row_within) = self.locate_row(row)?;
        Some(self.row_text(message_index, line_index, row_within))
    }

    fn row_text(&self, message_index: usize, line_index: usize, row_within: usize) -> &str {
        let Some(cached) = self.entries.get(message_index).and_then(Option::as_ref) else {
            return "";
        };
        let Some(wrapped) = cached.wrapped_lines.get(line_index) else {
            return "";
        };
        &wrapped.text[wrapped.row_boundaries[row_within]..wrapped.row_boundaries[row_within + 1]]
    }

    /// Inclusive cell bounds of the same-class run (word) under `pos`. The
    /// run expands across soft-wrap boundaries within the logical line: a
    /// non-empty wrap gap (whitespace the wrapper dropped) separates words,
    /// while an empty gap means a hard-split word (URL) that continues on the
    /// next row. `None` when the click lands past the end of the row or
    /// transcript.
    pub fn word_bounds_at(&self, pos: SelectionPos) -> Option<(SelectionPos, SelectionPos)> {
        use unicode_width::UnicodeWidthChar;

        #[derive(Clone, Copy, PartialEq)]
        enum CharClass {
            Whitespace,
            Word,
            Punctuation,
        }
        fn classify(ch: char) -> CharClass {
            if ch.is_whitespace() {
                CharClass::Whitespace
            } else if ch.is_alphanumeric() || ch == '_' {
                CharClass::Word
            } else {
                CharClass::Punctuation
            }
        }

        let (message_index, line_index, clicked_row_within) = self.locate_row(pos.row)?;
        let cached = self.entries.get(message_index).and_then(Option::as_ref)?;
        let wrapped = cached.wrapped_lines.get(line_index)?;
        let line_first_abs_row = pos.row - clicked_row_within;

        // Cells across the whole logical line, in reading order. `None`
        // position marks whitespace the wrapper dropped at a soft wrap — it
        // separates runs like any other whitespace but cannot be selected.
        let mut cells: Vec<(Option<SelectionPos>, CharClass)> = Vec::new();
        let mut clicked: Option<usize> = None;
        for row_within in 0..wrapped.row_count() {
            let text = self.row_text(message_index, line_index, row_within);
            let mut col = wrapped.row_indent(row_within);
            for ch in text.chars() {
                let width = ch.width().unwrap_or(0);
                if row_within == clicked_row_within
                    && col <= pos.col
                    && pos.col < col + width.max(1)
                {
                    clicked = Some(cells.len());
                }
                cells.push((
                    Some(SelectionPos {
                        row: line_first_abs_row + row_within,
                        col,
                    }),
                    classify(ch),
                ));
                col += width;
            }
            let separates = wrapped
                .wrap_gaps
                .get(row_within)
                .is_some_and(|gap| !gap.is_empty());
            if separates {
                cells.push((None, CharClass::Whitespace));
            }
        }

        let clicked = clicked?;
        let class = cells[clicked].1;
        let mut first = clicked;
        while first > 0 && cells[first - 1].1 == class {
            first -= 1;
        }
        let mut last = clicked;
        while last + 1 < cells.len() && cells[last + 1].1 == class {
            last += 1;
        }
        // Virtual gap cells have no position; shrink to the real ends.
        while first < last && cells[first].0.is_none() {
            first += 1;
        }
        while last > first && cells[last].0.is_none() {
            last -= 1;
        }
        Some((cells[first].0?, cells[last].0?))
    }

    /// Inclusive cell bounds of the whole logical (unwrapped) line under
    /// `pos`: from column 0 of its first visual row to the last character's
    /// leading column on its last visual row.
    pub fn line_bounds_at(&self, pos: SelectionPos) -> Option<(SelectionPos, SelectionPos)> {
        use unicode_width::UnicodeWidthChar;

        let (message_index, line_index, row_within) = self.locate_row(pos.row)?;
        let cached = self.entries.get(message_index).and_then(Option::as_ref)?;
        let wrapped = cached.wrapped_lines.get(line_index)?;
        let first_abs_row = pos.row - row_within;
        let last_row_within = wrapped.row_count().saturating_sub(1);
        let last_text = self.row_text(message_index, line_index, last_row_within);
        let mut col = wrapped.row_indent(last_row_within);
        let mut last_leading_col = col;
        for ch in last_text.chars() {
            last_leading_col = col;
            col += ch.width().unwrap_or(0);
        }
        Some((
