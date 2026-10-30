use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
#[cfg(not(test))]
use std::sync::OnceLock;

use image::imageops::FilterType;
use image::{DynamicImage, Rgba, RgbaImage};
use qwertty::{TerminalIdentity, TerminalProgram};
use ratatui::Frame;
use ratatui::layout::Rect;
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, BorderType, Borders, Clear, Paragraph};
use ratatui_image::picker::{Picker, ProtocolType};
use ratatui_image::protocol::StatefulProtocol;
use ratatui_image::{FontSize, Resize, StatefulImage};
use unicode_width::UnicodeWidthStr;

use crate::composer_images::TuiImage;
use crate::display_text::truncate_to_display_width;
use crate::theme::Theme;

const THUMBNAIL_MAX_COLS: u16 = 40;
const THUMBNAIL_MAX_ROWS: u16 = 8;
const COMPOSER_PREVIEW_MAX_ROWS: u16 = 16;
const VIEWER_MIN_WIDTH: u16 = 28;
const VIEWER_MIN_HEIGHT: u16 = 10;
const VIEWER_MAX_ZOOM: u16 = 800;
const VIEWER_ZOOM_STEP: u16 = 25;
const DEFAULT_CELL_PIXEL_SIZE: (u16, u16) = (10, 20);
pub(crate) const VIEWER_PAN_STEP: i16 = 10;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum NativeImageProtocol {
    None,
    Kitty,
    Iterm2,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ImageRenderProfile {
    protocol: NativeImageProtocol,
    cell_size: (u16, u16),
}

impl ImageRenderProfile {
    #[cfg(not(test))]
    pub(crate) fn detect() -> Self {
        let identity = qwertty::caps::identity_from_env(None, qwertty::caps::std_env_source);
        Self::from_identity(&identity, terminal_cell_pixel_size())
    }

    fn from_identity(identity: &TerminalIdentity, cell_size: (u16, u16)) -> Self {
        let inside_multiplexer = !identity.mux_stack.is_empty();
        let protocol = if inside_multiplexer {
            NativeImageProtocol::None
        } else {
            match identity.program.as_ref() {
                Some(TerminalProgram::Kitty | TerminalProgram::Ghostty) => {
                    NativeImageProtocol::Kitty
                }
                Some(TerminalProgram::Iterm2 | TerminalProgram::WezTerm) => {
                    NativeImageProtocol::Iterm2
                }
                _ => NativeImageProtocol::None,
            }
        };
        Self {
            protocol,
            cell_size,
        }
    }
}

#[cfg(not(test))]
fn detected_image_render_profile() -> ImageRenderProfile {
    static PROFILE: OnceLock<ImageRenderProfile> = OnceLock::new();
    *PROFILE.get_or_init(ImageRenderProfile::detect)
}

#[cfg(test)]
fn native_image_rendering_active() -> bool {
    false
}

#[cfg(not(test))]
fn native_image_rendering_active() -> bool {
    detected_image_render_profile().protocol != NativeImageProtocol::None
}

#[cfg(not(test))]
fn terminal_cell_pixel_size() -> (u16, u16) {
    crossterm::terminal::window_size()
        .ok()
        .and_then(|window| {
            (window.columns > 0 && window.rows > 0 && window.width > 0 && window.height > 0).then(
                || {
                    (
                        window.width.div_ceil(window.columns).max(1),
                        window.height.div_ceil(window.rows).max(1),
                    )
                },
            )
        })
        .unwrap_or(DEFAULT_CELL_PIXEL_SIZE)
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(crate) enum ImageRenderSurface {
    Transcript,
    Composer,
    Viewer,
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
struct NativeImageKey {
    source: usize,
    encoded_len: usize,
    surface: ImageRenderSurface,
    zoom_percent: u16,
    pan_x: i16,
    pan_y: i16,
}

pub(crate) struct ImageRenderState {
    profile: ImageRenderProfile,
    picker: Option<Picker>,
    cache: HashMap<NativeImageKey, Option<StatefulProtocol>>,
}

impl fmt::Debug for ImageRenderState {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ImageRenderState")
            .field("profile", &self.profile)
            .field("cached_images", &self.cache.len())
            .finish()
    }
}

impl Default for ImageRenderState {
    fn default() -> Self {
        #[cfg(test)]
        let profile = ImageRenderProfile {
            protocol: NativeImageProtocol::None,
            cell_size: DEFAULT_CELL_PIXEL_SIZE,
        };
        #[cfg(not(test))]
        let profile = detected_image_render_profile();
        Self::new(profile)
    }
}

impl ImageRenderState {
    fn new(profile: ImageRenderProfile) -> Self {
        let picker = match profile.protocol {
            NativeImageProtocol::None => None,
            protocol => {
                #[allow(deprecated)]
                let mut picker = Picker::from_fontsize(FontSize::from(profile.cell_size));
                picker.set_protocol_type(match protocol {
                    NativeImageProtocol::Kitty => ProtocolType::Kitty,
                    NativeImageProtocol::Iterm2 => ProtocolType::Iterm2,
                    NativeImageProtocol::None => unreachable!(),
                });
                Some(picker)
            }
        };
        Self {
            profile,
            picker,
            cache: HashMap::new(),
        }
    }

    fn supports_native_images(&self) -> bool {
        self.picker.is_some()
    }

    pub(crate) fn paint_native(
        &mut self,
        frame: &mut Frame,
        image: &TuiImage,
        area: Rect,
        surface: ImageRenderSurface,
        zoom_percent: u16,
        pan_x: i16,
        pan_y: i16,
    ) -> bool {
        if area.is_empty() {
            return false;
        }
        let Some(picker) = self.picker.as_ref() else {
            return false;
        };
        let Some(bytes) = image.encoded.as_ref() else {
            return false;
        };
        let key = NativeImageKey {
            source: bytes.as_ptr() as usize,
            encoded_len: bytes.len(),
            surface,
            zoom_percent,
            pan_x,
            pan_y,
        };
        let protocol = self.cache.entry(key).or_insert_with(|| {
            decode_view(image, zoom_percent, pan_x, pan_y)
                .map(|decoded| picker.new_resize_protocol(decoded))
        });
        let Some(protocol) = protocol.as_mut() else {
            return false;
        };
        let resize = Resize::Fit(Some(ratatui_image::FilterType::Lanczos3));
        let fitted = protocol.size_for(resize.clone(), area.as_size());
        let target = Rect::new(
            area.x + area.width.saturating_sub(fitted.width) / 2,
            area.y + area.height.saturating_sub(fitted.height) / 2,
            fitted.width,
            fitted.height,
        );
        frame.render_widget(Clear, area);
        frame.render_stateful_widget(StatefulImage::new().resize(resize), target, protocol);
        protocol
            .last_encoding_result()
            .is_none_or(|result| result.is_ok())
    }
}

#[derive(Clone)]
pub(crate) struct ImageViewerState {
    image: TuiImage,
    decoded: Arc<RgbaImage>,
    zoom_percent: u16,
    pan_x: i16,
    pan_y: i16,
}

impl fmt::Debug for ImageViewerState {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ImageViewerState")
            .field("image", &self.image)
            .field("zoom_percent", &self.zoom_percent)
            .field("pan_x", &self.pan_x)
            .field("pan_y", &self.pan_y)
            .finish()
    }
}

#[derive(Clone, Debug)]
pub(crate) struct ImageHitArea {
    pub(crate) rect: Rect,
    pub(crate) preview_rect: Option<Rect>,
    pub(crate) target: ImageHitTarget,
}

#[derive(Clone, Debug)]
pub(crate) enum ImageHitTarget {
    Image(TuiImage),
    ToolResult { call_id: String },
}

pub(crate) fn open_tool_image(
    image: deepanvil_core::conversation::ImageInput,
) -> Result<ImageViewerState, String> {
    use base64::Engine as _;
    let deepanvil_core::conversation::ImageSource::Base64 { media_type, data } = image.source else {
        return Err("this image source has no local preview bytes".to_string());
    };
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(data)
        .map_err(|error| error.to_string())?;
    let (width, height) = image::ImageReader::new(std::io::Cursor::new(&bytes))
        .with_guessed_format()
        .map_err(|error| error.to_string())?
        .into_dimensions()
        .map_err(|error| error.to_string())?;
    ImageViewerState::open(TuiImage {
        label: "[Screenshot]".to_string(),
        media_type,
        encoded: Some(Arc::from(bytes)),
        width,
        height,
        source_name: None,
    })
}

impl ImageViewerState {
    pub(crate) fn open(image: TuiImage) -> Result<Self, String> {
        let bytes = image
            .encoded
            .as_deref()
            .ok_or_else(|| "this image source has no local preview bytes".to_string())?;
        let pixels = u64::from(image.width).saturating_mul(u64::from(image.height));
        if pixels == 0 || pixels > crate::clipboard_image::MAX_COMPOSER_IMAGE_PIXELS {
            return Err("image dimensions are unavailable or exceed the preview limit".to_string());
        }
        let decoded = image::load_from_memory(bytes)
            .map_err(|error| format!("failed to decode image preview: {error}"))?
            .to_rgba8();
        Ok(Self {
            image,
            decoded: Arc::new(decoded),
            zoom_percent: 100,
            pan_x: 0,
            pan_y: 0,
        })
    }

    pub(crate) fn zoom_in(&mut self) {
        self.zoom_percent = self
            .zoom_percent
            .saturating_add(VIEWER_ZOOM_STEP)
            .min(VIEWER_MAX_ZOOM);
    }

    pub(crate) fn zoom_out(&mut self) {
        self.zoom_percent = self.zoom_percent.saturating_sub(VIEWER_ZOOM_STEP).max(100);
        if self.zoom_percent == 100 {
            self.pan_x = 0;
            self.pan_y = 0;
        }
    }

    pub(crate) fn reset_view(&mut self) {
        self.zoom_percent = 100;
        self.pan_x = 0;
        self.pan_y = 0;
    }

    pub(crate) fn pan(&mut self, dx: i16, dy: i16) {
        if self.zoom_percent == 100 {
            return;
        }
        self.pan_x = self.pan_x.saturating_add(dx).clamp(-100, 100);
        self.pan_y = self.pan_y.saturating_add(dy).clamp(-100, 100);
    }
}

pub(crate) fn thumbnail_lines(
    image: &TuiImage,
    available_width: usize,
    theme: &Theme,
) -> Vec<Line<'static>> {
    if native_image_rendering_active() {
        return native_preview_lines(image, available_width, THUMBNAIL_MAX_ROWS, theme);
    }
    preview_lines(image, available_width, THUMBNAIL_MAX_ROWS, theme)
}

fn native_preview_lines(
    image: &TuiImage,
    available_width: usize,
    max_rows: u16,
    theme: &Theme,
) -> Vec<Line<'static>> {
    let width = available_width.min(u16::MAX as usize) as u16;
    let rows = preview_rows_for_bounds(image, width, max_rows);
    if width < 8 || rows == 0 {
        return preview_lines(image, available_width, max_rows, theme);
    }
    let metadata = image_metadata(image);
    let title =
        truncate_to_display_width(&format!("  {}  {}", image.label, metadata), width as usize);
    let mut lines = Vec::with_capacity(usize::from(rows) + 2);
    lines.push(Line::from(Span::styled(
        title,
        Style::default().fg(theme.user).add_modifier(Modifier::BOLD),
    )));
    lines.extend((0..rows).map(|_| Line::from("")));
    lines.push(Line::from(""));
    lines
}

fn preview_lines(
    image: &TuiImage,
    available_width: usize,
    max_rows: u16,
    theme: &Theme,
) -> Vec<Line<'static>> {
    let width = available_width.min(u16::MAX as usize) as u16;
    if width < 8 {
        return vec![Line::from(Span::styled(
            image.label.clone(),
            Style::default().fg(theme.user),
        ))];
    }
    let metadata = image_metadata(image);
    let title =
        truncate_to_display_width(&format!("  {}  {}", image.label, metadata), width as usize);
    let mut lines = vec![Line::from(Span::styled(
        title,
        Style::default().fg(theme.user).add_modifier(Modifier::BOLD),
    ))];
    let max_cols = width.saturating_sub(4).min(THUMBNAIL_MAX_COLS);
    let pixels = u64::from(image.width).saturating_mul(u64::from(image.height));
    if pixels == 0 || pixels > crate::clipboard_image::MAX_COMPOSER_IMAGE_PIXELS {
        lines.push(Line::from(Span::styled(
            "  preview unavailable",
            Style::default().fg(theme.muted),
        )));
        lines.push(Line::from(""));
        return lines;
    }
    let Some(bytes) = image.encoded.as_deref() else {
        lines.push(Line::from(Span::styled(
            "  preview unavailable",
            Style::default().fg(theme.muted),
        )));
        lines.push(Line::from(""));
        return lines;
    };
    let Ok(decoded) = image::load_from_memory(bytes) else {
        lines.push(Line::from(Span::styled(
            "  preview unavailable",
            Style::default().fg(theme.muted),
        )));
        lines.push(Line::from(""));
        return lines;
    };
    lines.extend(raster_lines(&decoded, max_cols, max_rows, 100, 0, 0, 2));
    lines.push(Line::from(""));
    lines
}

pub(crate) fn render_viewer(
    frame: &mut Frame,
    state: &ImageViewerState,
    image_renderer: &mut ImageRenderState,
    theme: &Theme,
) -> Option<Rect> {
    let area = frame.area();
    if area.width < VIEWER_MIN_WIDTH || area.height < VIEWER_MIN_HEIGHT {
        return None;
    }
    let width = ((u32::from(area.width) * 9) / 10)
        .max(u32::from(VIEWER_MIN_WIDTH))
        .min(u32::from(area.width)) as u16;
    let height = ((u32::from(area.height) * 9) / 10)
        .max(u32::from(VIEWER_MIN_HEIGHT))
        .min(u32::from(area.height)) as u16;
    let popup = Rect::new(
        area.x + area.width.saturating_sub(width) / 2,
        area.y + area.height.saturating_sub(height) / 2,
        width,
        height,
    );
    frame.render_widget(Clear, popup);
    let title = state
        .image
        .source_name
        .as_deref()
        .unwrap_or(state.image.label.as_str());
    let title = sanitize_single_line(title);
    let suffix = format!(
        " · {}% · {} ",
        state.zoom_percent,
        image_metadata(&state.image)
    );
    let suffix_width = UnicodeWidthStr::width(suffix.as_str()).min(u16::MAX as usize) as u16;
    let title = format!(
        " {}{}",
        truncate_to_display_width(
            &title,
            width.saturating_sub(2).saturating_sub(suffix_width) as usize,
        ),
        suffix
    );
    let block = Block::default()
        .borders(Borders::ALL)
        .border_type(BorderType::Rounded)
        .title(title)
        .border_style(Style::default().fg(theme.border))
        .style(Style::default().bg(Color::Reset));
    let inner = block.inner(popup);
    frame.render_widget(block, popup);
    if inner.is_empty() {
        return Some(popup);
    }
    if !image_renderer.supports_native_images() {
        let lines = raster_lines_from_rgba(
            state.decoded.as_ref(),
            inner.width,
            inner.height,
            state.zoom_percent,
            state.pan_x,
            state.pan_y,
            0,
        );
        frame.render_widget(
            Paragraph::new(lines).style(Style::default().bg(Color::Reset)),
            inner,
        );
    }
    image_renderer.paint_native(
        frame,
        &state.image,
        inner,
        ImageRenderSurface::Viewer,
        state.zoom_percent,
        state.pan_x,
        state.pan_y,
    );
    Some(popup)
}

pub(crate) fn render_composer_preview(
    frame: &mut Frame,
    area: Rect,
    image: &TuiImage,
    image_renderer: &mut ImageRenderState,
    theme: &Theme,
) -> Option<Rect> {
    if area.width < 16 || area.height < 5 {
        return None;
    }
    let width = area.width.min(48);
    let preview_rows = area.height.saturating_sub(2).min(COMPOSER_PREVIEW_MAX_ROWS);
    let mut lines = if image_renderer.supports_native_images() {
        native_preview_lines(
            image,
            width.saturating_sub(2) as usize,
            preview_rows.saturating_sub(1),
            theme,
        )
    } else {
        preview_lines(
            image,
            width.saturating_sub(2) as usize,
            preview_rows.saturating_sub(1),
            theme,
        )
    };
    if lines.last().is_some_and(|line| line.spans.is_empty()) {
        lines.pop();
    }
    lines.truncate(preview_rows as usize);
    let height = (lines.len() as u16).saturating_add(2).min(area.height);
    let popup = Rect::new(
        area.x + area.width.saturating_sub(width) / 2,
        area.y + area.height.saturating_sub(height),
        width,
        height,
    );
    frame.render_widget(Clear, popup);
    let block = Block::default()
        .borders(Borders::ALL)
        .border_type(BorderType::Rounded)
        .border_style(Style::default().fg(theme.border));
    let inner = block.inner(popup);
    frame.render_widget(Paragraph::new(lines).block(block), popup);
    let image_area = Rect::new(
        inner.x.saturating_add(2),
        inner.y.saturating_add(1),
        inner.width.saturating_sub(2),
        inner.height.saturating_sub(1),
    );
    image_renderer.paint_native(
        frame,
        image,
        image_area,
        ImageRenderSurface::Composer,
        100,
        0,
        0,
    );
    Some(popup)
}

fn image_metadata(image: &TuiImage) -> String {
    let dimensions = if image.width > 0 && image.height > 0 {
        format!("{}x{}", image.width, image.height)
    } else {
        "unknown size".to_string()
    };
    let format = sanitize_single_line(
        image
            .media_type
            .strip_prefix("image/")
            .unwrap_or(image.media_type.as_str()),
    );
    format!("{dimensions} · {format}")
}

fn sanitize_single_line(value: &str) -> String {
    value
        .chars()
        .map(|character| {
            if character.is_control() {
                ' '
            } else {
                character
            }
        })
        .collect()
}

fn raster_lines(
    image: &DynamicImage,
    max_cols: u16,
    max_rows: u16,
    zoom_percent: u16,
    pan_x: i16,
    pan_y: i16,
    indent: usize,
) -> Vec<Line<'static>> {
    raster_lines_from_rgba(
        &image.to_rgba8(),
        max_cols,
        max_rows,
        zoom_percent,
        pan_x,
        pan_y,
        indent,
    )
}

fn raster_lines_from_rgba(
    image: &RgbaImage,
    max_cols: u16,
    max_rows: u16,
    zoom_percent: u16,
    pan_x: i16,
    pan_y: i16,
    indent: usize,
) -> Vec<Line<'static>> {
    if max_cols == 0 || max_rows == 0 || image.width() == 0 || image.height() == 0 {
        return Vec::new();
    }
    let zoom = u32::from(zoom_percent.max(100));
    let crop_width = image.width().saturating_mul(100).div_ceil(zoom).max(1);
    let crop_height = image.height().saturating_mul(100).div_ceil(zoom).max(1);
    let max_x = image.width().saturating_sub(crop_width);
    let max_y = image.height().saturating_sub(crop_height);
    let x = pan_offset(max_x, pan_x);
    let y = pan_offset(max_y, pan_y);
    let crop = image::imageops::crop_imm(image, x, y, crop_width, crop_height).to_image();

    let (target_width, target_height) =
        fitted_raster_dimensions(crop.width(), crop.height(), max_cols, max_rows);
    let resized = image::imageops::resize(&crop, target_width, target_height, FilterType::Lanczos3);

    let mut lines = Vec::with_capacity(target_height.div_ceil(2) as usize);
    for y in (0..target_height).step_by(2) {
        let mut spans = Vec::with_capacity(target_width as usize + usize::from(indent > 0));
        if indent > 0 {
            spans.push(Span::raw(" ".repeat(indent)));
        }
        for x in 0..target_width {
            let top = flatten(*resized.get_pixel(x, y));
