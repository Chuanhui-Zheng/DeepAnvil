//! Animated welcome mark for DeepAnvil.
//!
//! The welcome screen shows a pixel forge emblem struck by an ember spark instead of
//! a mascot. The mark is drawn with half-block cells so it stays crisp on
//! truecolor terminals and collapses cleanly to text on narrow or monochrome
//! terminals (handled by the caller).

use std::time::{Duration, Instant};

use ratatui::style::{Color, Style};
use ratatui::text::Span;

/// A wide deepanvil with a horn on the left and a heavy stepped foot.
const LARGE_SPRITE: [&str; 38] = [
    "..................................",
    "..................................",
    "..................................",
    "..................................",
    "..................................",
    "..................................",
    "...........WWWWWWWWWWWW...........",
    "........WWWWWWWWWWWWWWWWWW........",
    "....BBWWWWWWWWWWWWWWWWWWWWWWBB....",
    ".BWWWWWWWWWWWWWWWWWWWWWWWWWWWWWWB.",
    "DBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBD",
    "..BBBBBBWWWWWWWWWWWWWWWWWWWWBBBB..",
    "....BBBBBBWWWWWWWWWWWWWWWWBBBB....",
    ".......BBBBBBBBBBBBBBBBBBBB.......",
    "..........BBBBBBBBBBBBBB..........",
    "...........BBBBBBBBBBBB...........",
    "............WBBBBBBBBD............",
    "............WBBBBBBBBD............",
    "............WBBBBBBBBD............",
    "............WBBBBBBBBD............",
    "............WBBBBBBBBD............",
    "............WBBBBBBBBD............",
    "...........BBBBBBBBBBBD...........",
    ".........BBBBBBBBBBBBBBBD.........",
    "......BBBBBBBBBBBBBBBBBBBBBD......",
    "....BBBBBBBBBBBBBBBBBBBBBBBBBD....",
    "...WBBBBBBBBBBBBBBBBBBBBBBBBBBD...",
    "...BBBBBBBBBBBBBBBBBBBBBBBBBBBD...",
    "...BBBBBBBBBBBBBBBBBBBBBBBBBBBD...",
    "..BBBBBBBBBBBBBBBBBBBBBBBBBBBBBD..",
    ".BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBD.",
    "DBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBD",
    "..DDDDDDDDDDDDDDDDDDDDDDDDDDDDDD..",
    "....DDDDDDDDDDDDDDDDDDDDDDDDDD....",
    "..................................",
    "..................................",
    "..................................",
    "..................................",
];

/// A compact deepanvil that fits beside the welcome copy on mid-size terminals.
const HEAD_SPRITE: [&str; 22] = [
    ".........................",
    ".........................",
    ".......WWWWWWWWWWW.......",
    "....WWWWWWWWWWWWWWWWW....",
    "..BBWWWWWWWWWWWWWWWWWBB..",
    "DBBBBBBBBBBBBBBBBBBBBBBBD",
    "..BBBBBBBBBBBBBBBBBBBBB..",
    ".....BBWWWWWWWWWWWBB.....",
    "........BBBBBBBBB........",
    ".........WBBBBBD.........",
    ".........WBBBBBD.........",
    ".........WBBBBBD.........",
    ".........WBBBBBD.........",
    "........BBBBBBBBD........",
    "......BBBBBBBBBBBBD......",
    "....BBBBBBBBBBBBBBBBD....",
    "...BBBBBBBBBBBBBBBBBBD...",
    "..BBBBBBBBBBBBBBBBBBBBD..",
    ".BBBBBBBBBBBBBBBBBBBBBBD.",
    "..DDDDDDDDDDDDDDDDDDDDD..",
    "....DDDDDDDDDDDDDDDDD....",
    ".........................",
];

const STEEL: Color = Color::Rgb(255, 140, 66);
const HIGHLIGHT: Color = Color::Rgb(255, 224, 186);
const SHADOW: Color = Color::Rgb(122, 58, 24);
const SPARK: Color = Color::Rgb(255, 208, 120);
const BOTTOM_MARGIN: usize = 2;

pub(crate) const WELCOME_ART_FRAMES: u32 = 48;
pub(crate) const WELCOME_ART_FRAME_INTERVAL: Duration = Duration::from_millis(80);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum WelcomeArt {
    Large,
    Head,
}

impl WelcomeArt {
    /// The deepanvil mark is symmetric around its centre column.
    pub(crate) const fn left_centre_correction(self) -> usize {
        0
    }

    pub(crate) const fn columns(self) -> usize {
        self.sprite()[0].len()
    }

    pub(crate) const fn rows(self) -> usize {
        (self.top_margin() + self.sprite().len() + BOTTOM_MARGIN) / 2
    }

    const fn sprite(self) -> &'static [&'static str] {
        match self {
            Self::Large => &LARGE_SPRITE,
            Self::Head => &HEAD_SPRITE,
        }
    }

    const fn top_margin(self) -> usize {
        match self {
            Self::Large => 2,
            Self::Head => 4,
        }
    }

    /// Canvas coordinates of the strike point on the top face. The first
    /// twelve frames drop an ember spark onto this point.
    const fn strike_point(self) -> (usize, usize) {
        match self {
            Self::Large => (17, 6),
            Self::Head => (12, 2),
        }
    }

    /// Renders a frame as half-block spans, with each row exactly `columns()` cells wide.
    pub(crate) fn lines(self, frame: Option<u32>) -> Vec<Vec<Span<'static>>> {
        let width = self.columns();
        let height = self.rows() * 2;
        let mut canvas = vec![None; width * height];
        let mut paint = |x: isize, y: isize, color| {
            if let (Ok(x), Ok(y)) = (usize::try_from(x), usize::try_from(y))
                && x < width
                && y < height
            {
                canvas[y * width + x] = Some(color);
            }
        };

        let sprite = self.sprite();
        let sprite_top = self.top_margin();
        for (y, row) in sprite.iter().enumerate() {
            for (x, pixel) in row.bytes().enumerate() {
                let color = match pixel {
                    b'B' => STEEL,
                    b'W' => HIGHLIGHT,
                    b'D' => SHADOW,
                    _ => continue,
                };
                paint(x as isize, (sprite_top + y) as isize, color);
            }
        }

        if let Some(t) = frame.filter(|&t| t < 12) {
            let (sx, sy) = self.strike_point();
            let radius = 1.0 + f64::from(t) * 0.45;
            for angle in [-0.7_f64, 0.0, 0.7] {
                let x = (sx as f64 + angle.sin() * radius).round();
                let y = (sprite_top as f64 + sy as f64 - 1.0 - angle.cos() * radius).round();
                paint(x as isize, y as isize, SPARK);
            }
        }

        canvas
            .chunks_exact(2 * width)
            .map(|pair| {
                let (top, bottom) = pair.split_at(width);
                let mut spans: Vec<Span<'static>> = Vec::new();
                for (&top, &bottom) in top.iter().zip(bottom) {
                    let style = Style::default();
                    let (glyph, style) = match (top, bottom) {
                        (Some(top), Some(bottom)) => ('▀', style.fg(top).bg(bottom)),
                        (Some(top), None) => ('▀', style.fg(top)),
                        (None, Some(bottom)) => ('▄', style.fg(bottom)),
                        (None, None) => (' ', style),
                    };
                    if let Some(last) = spans.last_mut()
                        && last.style == style
                        && last.content.starts_with(glyph)
                    {
                        last.content.to_mut().push(glyph);
                    } else {
                        spans.push(Span::styled(glyph.to_string(), style));
                    }
                }
                spans
            })
            .collect()
    }
}

/// Plays one welcome animation per visit when motion is enabled.
#[derive(Default)]
pub(crate) struct WelcomeArtAnimation {
    enabled: bool,
    started_at: Option<Instant>,
    frame: Option<u32>,
}

impl WelcomeArtAnimation {
    pub(crate) fn set_enabled(&mut self, enabled: bool) {
        self.enabled = enabled;
        if !enabled {
            self.restart();
        }
    }

    pub(crate) fn restart(&mut self) {
        self.started_at = None;
        self.frame = None;
    }

    /// Keeps the start time after the last frame so a visible welcome plays only once.
    /// Returns whether the frame to draw has changed.
    pub(crate) fn sync(&mut self, now: Instant, welcome_visible: bool) -> bool {
        let next = if self.enabled && welcome_visible {
            let started_at = *self.started_at.get_or_insert(now);
            let elapsed = now.duration_since(started_at);
            let frame = elapsed.as_millis() / WELCOME_ART_FRAME_INTERVAL.as_millis();
            u32::try_from(frame)
                .ok()
                .filter(|&frame| frame < WELCOME_ART_FRAMES)
        } else {
            self.started_at = None;
            None
        };
        std::mem::replace(&mut self.frame, next) != next
    }

    pub(crate) fn frame(&self) -> Option<u32> {
        self.frame
    }

    pub(crate) fn is_playing(&self) -> bool {
        self.frame.is_some()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use unicode_width::UnicodeWidthStr;

    #[test]
    fn sprites_have_the_approved_dimensions_and_palette() {
        for (art, width, height) in [(WelcomeArt::Large, 34, 38), (WelcomeArt::Head, 25, 22)] {
            let sprite = art.sprite();
            assert_eq!(sprite.len(), height);
            for row in sprite {
                assert_eq!(row.len(), width);
                assert!(
                    row.bytes()
                        .all(|pixel| matches!(pixel, b'.' | b'B' | b'W' | b'D'))
                );
            }
        }
    }

    #[test]
    fn strike_point_is_the_top_centre_of_the_deepanvil() {
        assert_eq!(WelcomeArt::Large.strike_point(), (17, 6));
        assert_eq!(WelcomeArt::Head.strike_point(), (12, 2));
    }

    #[test]
    fn every_frame_fills_the_canvas_and_only_the_first_twelve_spark() {
        for (art, columns, rows) in [(WelcomeArt::Large, 34, 21), (WelcomeArt::Head, 25, 14)] {
            for frame in (0..WELCOME_ART_FRAMES).map(Some).chain([None]) {
                let lines = art.lines(frame);
                assert_eq!(lines.len(), rows, "{art:?} frame {frame:?}");
                for row in &lines {
                    assert_eq!(
                        row.iter().map(|span| span.content.width()).sum::<usize>(),
                        columns,
                        "{art:?} frame {frame:?}"
                    );
                }
                assert_eq!(
                    lines
                        .iter()
                        .flatten()
                        .any(|span| [span.style.fg, span.style.bg].contains(&Some(SPARK))),
                    frame.is_some_and(|frame| frame < 12),
                    "{art:?} frame {frame:?}"
                );
            }
        }
    }

    #[test]
    fn deepanvil_mark_uses_ember_steel_colors() {
        let still: Vec<_> = WelcomeArt::Large
            .lines(None)
            .into_iter()
            .flatten()
            .collect();
        let colors: Vec<_> = still
            .iter()
            .flat_map(|span| [span.style.fg, span.style.bg])
            .flatten()
            .collect();
        assert!(colors.contains(&STEEL), "deepanvil body is ember steel");
        assert!(colors.contains(&HIGHLIGHT), "top face has a pale highlight");
        assert!(colors.contains(&SHADOW), "base has a dark foot");
        assert!(!colors.contains(&SPARK), "still frame has no flying spark");
    }

    #[test]
    fn spark_frames_do_not_move_the_deepanvil_itself() {
        let still = WelcomeArt::Large.lines(None);
        for frame in 0..12 {
            let animated = WelcomeArt::Large.lines(Some(frame));
            for (still_row, animated_row) in still.iter().zip(&animated) {
                let still_steel: String = still_row
                    .iter()
                    .filter(|span| span.style.fg == Some(STEEL) || span.style.bg == Some(STEEL))
                    .map(|span| span.content.as_ref())
                    .collect();
                let animated_steel: String = animated_row
                    .iter()
                    .filter(|span| span.style.fg == Some(STEEL) || span.style.bg == Some(STEEL))
                    .map(|span| span.content.as_ref())
                    .collect();
                assert_eq!(still_steel, animated_steel, "frame {frame}");
            }
        }
    }

    #[test]
    fn animation_plays_once_per_visit_using_elapsed_time() {
        let now = Instant::now();
        let mut animation = WelcomeArtAnimation::default();
        assert!(!animation.sync(now, true));
        assert_eq!(animation.frame(), None);
        assert!(!animation.is_playing());

        animation.set_enabled(true);
        assert!(animation.sync(now, true));
        assert_eq!(animation.frame(), Some(0));
        assert!(animation.is_playing());
        assert!(!animation.sync(now + Duration::from_millis(79), true));
        assert!(animation.sync(now + Duration::from_millis(400), true));
        assert_eq!(animation.frame(), Some(5));
        assert!(animation.sync(now + Duration::from_millis(3839), true));
        assert_eq!(animation.frame(), Some(47));
        assert!(animation.sync(now + Duration::from_millis(3840), true));
        assert_eq!(animation.frame(), None);
        assert!(!animation.is_playing());
        assert!(!animation.sync(now + Duration::from_secs(5), true));
        assert_eq!(animation.frame(), None);

        assert!(!animation.sync(now + Duration::from_secs(6), false));
        assert!(animation.sync(now + Duration::from_secs(7), true));
        assert_eq!(animation.frame(), Some(0));
        assert!(animation.sync(now + Duration::from_secs(8), false));
        assert!(!animation.is_playing());
        assert!(animation.sync(now + Duration::from_secs(9), true));
        assert_eq!(animation.frame(), Some(0));

        // A fresh conversation can replace an empty one between renderer iterations.
        animation.restart();
        assert!(animation.sync(now + Duration::from_secs(10), true));
        assert_eq!(animation.frame(), Some(0));
    }
}
