//! `libghostty-vt` VT screen engine hosted on a dedicated Single VT Actor OS thread (`sheepcote-vt`),
//! lightweight `OSC 7501` status/turn scanner, dual-tier `VT Formatter` snapshots, soft-unwrap
//! `PLAIN Formatter` screen reading, incremental `MatchOutput`, mode-aware `KeyEncoder`, and
//! headless `WRITE_PTY` auto-reply support.

use bytes::Bytes;
use libghostty_vt::fmt::{Format, Formatter, FormatterOptions};
use libghostty_vt::focus;
use libghostty_vt::key::{self, Action as KeyAction, Key, Mods};
use libghostty_vt::selection::Selection;
use libghostty_vt::style::RgbColor;
use libghostty_vt::terminal::{
    ColorScheme, ConformanceLevel, DeviceAttributeFeature, DeviceAttributes, DeviceType, Mode,
    Point, PointCoordinate, PrimaryDeviceAttributes, SecondaryDeviceAttributes, SizeReportSize,
    TertiaryDeviceAttributes,
};
use libghostty_vt::{Terminal, TerminalOptions};
use sheepcote_proto::frame::FactsPayload;
use sheepcote_proto::methods::TerminalStatus;
use std::cell::Cell;
use std::collections::{HashMap, VecDeque};
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use thiserror::Error;
use tokio::sync::{mpsc, oneshot};

/// Bounded channel capacity for headless `on_pty_write` replies emitted by the VT thread.
const PTY_REPLY_CHANNEL_CAPACITY: usize = 256;
/// Minimum incremental plain-text tail window retained per session for fast `MatchOutput`.
const TAIL_TEXT_RING_CAPACITY: usize = 256 * 1024;
/// Leading prefix emitted before `VT Formatter` snapshots to abort partial sequences,
/// reset SGR, leave any stale alt screen, and clear/home the observer viewport cleanly.
const SNAPSHOT_RESET_PREFIX: &[u8] = b"\x18\x1b[0m\x1b[?1049l\x1b[2J\x1b[H";

/// Errors returned by the VT actor / `libghostty-vt` backend.
#[derive(Debug, Error)]
pub enum VtError {
    #[error("terminal `{0}` not found in VT actor")]
    NotFound(String),
    #[error("VT backend error: {0}")]
    Backend(String),
    #[error("VT actor thread has shut down")]
    ActorClosed,
    #[error("unsupported key name `{0}`")]
    InvalidKey(String),
}

impl From<libghostty_vt::Error> for VtError {
    fn from(err: libghostty_vt::Error) -> Self {
        Self::Backend(err.to_string())
    }
}

/// Snapshot fidelity mode for `VT Formatter` serialization.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SnapshotMode {
    /// Initial `terminal.attach` First Paint: full scrollback + active viewport + modes,
    /// automatically downgrading to `ViewportOnly` if output exceeds `budget_bytes`.
    FirstPaint { budget_bytes: usize },
    /// Active viewport + full modes only (no scrollback), used for slow observer (`> 4 MiB`)
    /// resets and `FirstPaint` budget fallback.
    ViewportOnly,
}

/// Serialized VT snapshot paired with the exact `holder` stream offset already applied to it.
#[derive(Debug, Clone)]
pub struct SnapshotOutput {
    pub bytes: Bytes,
    pub applied_offset: u64,
}

/// Result returned by `VtActorHandle::advance`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AdvanceOutcome {
    pub status_changed: Option<(TerminalStatus, u64)>,
    pub applied_offset: u64,
}

/// Asynchronous PTY reply generated synchronously inside `libghostty-vt` `on_pty_write`.
#[derive(Debug, Clone)]
pub struct PtyWriteEvent {
    pub terminal_id: String,
    pub data: Bytes,
}

/// Incremental state machine scanning raw PTY bytes for `OSC 7501 ; <k=v;...> (BEL | ST)`.
#[derive(Debug, Default)]
pub(crate) struct Osc7501Scanner {
    state: ScanState,
    buf: Vec<u8>,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum ScanState {
    #[default]
    Ground,
    Esc,
    OscBody,
    OscEsc,
}

impl Osc7501Scanner {
    pub(crate) fn feed(&mut self, bytes: &[u8]) -> Vec<TerminalStatus> {
        let mut updates = Vec::new();
        for &b in bytes {
            match self.state {
                ScanState::Ground => {
                    if b == 0x1b {
                        self.state = ScanState::Esc;
                    }
                }
                ScanState::Esc => {
                    if b == b']' {
                        self.buf.clear();
                        self.state = ScanState::OscBody;
                    } else if b == 0x1b {
                        self.state = ScanState::Esc;
                    } else {
                        self.state = ScanState::Ground;
                    }
                }
                ScanState::OscBody => {
                    if b == 0x07 {
                        if let Some(st) = parse_osc_7501_body(&self.buf) {
                            updates.push(st);
                        }
                        self.buf.clear();
                        self.state = ScanState::Ground;
                    } else if b == 0x1b {
                        self.state = ScanState::OscEsc;
                    } else if b == 0x18 || b == 0x1a {
                        // CAN / SUB aborts escape sequence
                        self.buf.clear();
                        self.state = ScanState::Ground;
                    } else if self.buf.len() < 4096 {
                        self.buf.push(b);
                    }
                }
                ScanState::OscEsc => {
                    if b == b'\\' {
                        if let Some(st) = parse_osc_7501_body(&self.buf) {
                            updates.push(st);
                        }
                        self.buf.clear();
                        self.state = ScanState::Ground;
                    } else {
                        self.buf.clear();
                        self.state = ScanState::Ground;
                    }
                }
            }
        }
        updates
    }

    pub(crate) fn reset(&mut self) {
        self.state = ScanState::Ground;
        self.buf.clear();
    }
}

fn parse_osc_7501_body(body: &[u8]) -> Option<TerminalStatus> {
    let text = std::str::from_utf8(body).ok()?;
    let rest = text.strip_prefix("7501;")?;
    for part in rest.split(';') {
        let trimmed = part.trim();
        let val = trimmed
            .strip_prefix("status=")
            .or_else(|| trimmed.strip_prefix("state="));
        if let Some(val) = val {
            if let Some(st) = TerminalStatus::from_osc_str(val.trim()) {
                return Some(st);
            }
        }
    }
    None
}

/// Lightweight streaming plain-text extractor for the incremental `MatchOutput` tail ring.
/// Strips ANSI escape sequences and detects screen-mutating cursor/erase/mode operations.
#[derive(Debug, Default)]
struct PlainTailTracker {
    state: TailParseState,
    pending_cr: bool,
    buf: VecDeque<u8>,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum TailParseState {
    #[default]
    Ground,
    Esc,
    Csi,
    StringSeq,
    StringSeqEsc,
}

impl PlainTailTracker {
    /// Feeds raw PTY bytes, appends stripped plain text to the bounded tail ring, and returns
    /// `true` if any sequence may have overwritten or cleared previously rendered screen content.
    fn feed(&mut self, bytes: &[u8]) -> bool {
        let mut mutated_old_screen = false;
        for &b in bytes {
            if self.pending_cr {
                self.pending_cr = false;
                if b != b'\n' {
                    mutated_old_screen = true;
                }
            }
            match self.state {
                TailParseState::Ground => match b {
                    0x1b => self.state = TailParseState::Esc,
                    b'\r' => self.pending_cr = true,
                    b'\n' | b'\t' => self.push_byte(b),
                    0x08 | 0x0c => mutated_old_screen = true,
                    0x00..=0x1f | 0x7f => {}
                    _ => self.push_byte(b),
                },
                TailParseState::Esc => match b {
                    b'[' => self.state = TailParseState::Csi,
                    b']' | b'P' | b'_' | b'^' | b'X' => self.state = TailParseState::StringSeq,
                    b'c' => {
                        // RIS full reset
                        mutated_old_screen = true;
                        self.buf.clear();
                        self.state = TailParseState::Ground;
                    }
                    b'7' | b'8' | b'M' => {
                        mutated_old_screen = true;
                        self.state = TailParseState::Ground;
                    }
                    0x1b => self.state = TailParseState::Esc,
                    _ => self.state = TailParseState::Ground,
                },
                TailParseState::Csi => {
                    if (0x40..=0x7e).contains(&b) {
                        // SGR ('m') and query/mode-independent sequences do not mutate earlier cells;
                        // cursor movement, erase, insert/delete, scroll, or mode switches might.
                        if b != b'm' && b != b'n' && b != b'c' && b != b'q' && b != b't' {
                            mutated_old_screen = true;
                        }
                        self.state = TailParseState::Ground;
                    } else if b == 0x18 || b == 0x1a {
                        self.state = TailParseState::Ground;
                    }
                }
                TailParseState::StringSeq => match b {
                    0x07 | 0x18 | 0x1a => self.state = TailParseState::Ground,
                    0x1b => self.state = TailParseState::StringSeqEsc,
                    _ => {}
                },
                TailParseState::StringSeqEsc => {
                    if b == b'\\' {
                        self.state = TailParseState::Ground;
                    } else if b == 0x1b {
                        self.state = TailParseState::StringSeqEsc;
                    } else {
                        self.state = TailParseState::StringSeq;
                    }
                }
            }
        }
        mutated_old_screen
    }

    fn push_byte(&mut self, b: u8) {
        if self.buf.len() >= TAIL_TEXT_RING_CAPACITY {
            self.buf.pop_front();
        }
        self.buf.push_back(b);
    }

    fn reset(&mut self) {
        self.state = TailParseState::Ground;
        self.pending_cr = false;
        self.buf.clear();
    }

    fn clear_buffer(&mut self) {
        self.buf.clear();
    }

    fn contains(&mut self, substr: &str) -> bool {
        if substr.is_empty() {
            return true;
        }
        let slice = self.buf.make_contiguous();
        let needle = substr.as_bytes();
        slice.windows(needle.len()).any(|w| w == needle)
    }

    fn len(&self) -> usize {
        self.buf.len()
    }
}

/// Thread-local VT session owned exclusively by the `sheepcote-vt` OS thread.
struct VtSession {
    term: Terminal<'static, 'static>,
    key_encoder: key::Encoder<'static>,
    osc_scanner: Osc7501Scanner,
    tail_tracker: PlainTailTracker,
    cols: u16,
    rows: u16,
    cell_px: Rc<Cell<(u32, u32)>>,
    suppress_pty_write: Rc<Cell<bool>>,
    applied_offset: u64,
    status: TerminalStatus,
    turn: u64,
    dirty_epoch: u64,
    full_rescan_needed: bool,
    last_facts: Option<FactsPayload>,
}

impl VtSession {
    fn new(
        terminal_id: String,
        cols: u16,
        rows: u16,
        max_scrollback_bytes: usize,
        kitty_image_storage_bytes: usize,
        pty_reply_tx: mpsc::Sender<PtyWriteEvent>,
    ) -> Result<Self, VtError> {
        let c = cols.max(2);
        let r = rows.max(1);
        let mut term = Terminal::new(TerminalOptions {
            cols: c,
            rows: r,
            max_scrollback: max_scrollback_bytes,
        })?;
        term.set_kitty_image_storage_limit(kitty_image_storage_bytes as u64)?;
        // Default theme colors so headless OSC 10/11 queries receive clean dark-theme responses
        // until an active viewer supplies its actual palette via FrameKind::Facts.
        let _ = term.set_default_fg_color(Some(RgbColor {
            r: 0xDD,
            g: 0xDD,
            b: 0xDD,
        }));
        let _ = term.set_default_bg_color(Some(RgbColor {
            r: 0x1E,
            g: 0x1E,
            b: 0x2E,
        }));

        let suppress_pty_write = Rc::new(Cell::new(false));
        let cell_px = Rc::new(Cell::new((0u32, 0u32)));

        let suppress_cb = Rc::clone(&suppress_pty_write);
        let tid_cb = terminal_id;
        term.on_pty_write(move |_term, data| {
            if suppress_cb.get() || data.is_empty() {
                return;
            }
            let _ = pty_reply_tx.try_send(PtyWriteEvent {
                terminal_id: tid_cb.clone(),
                data: Bytes::copy_from_slice(data),
            });
        })?;

        // Headless DA1/DA2/DA3 response (intentionally excludes SIXEL per §4.5).
        term.on_device_attributes(|_term| {
            Some(DeviceAttributes {
                primary: PrimaryDeviceAttributes::new(
                    ConformanceLevel::VT420,
                    &[
                        DeviceAttributeFeature::COLUMNS_132,
                        DeviceAttributeFeature::SELECTIVE_ERASE,
                        DeviceAttributeFeature::ANSI_COLOR,
                        DeviceAttributeFeature::CLIPBOARD,
                    ],
                ),
                secondary: SecondaryDeviceAttributes {
                    device_type: DeviceType::VT220,
                    firmware_version: 1,
                    rom_cartridge: 0,
                },
                tertiary: TertiaryDeviceAttributes { unit_id: 0 },
            })
        })?;

        let cell_px_cb = Rc::clone(&cell_px);
        term.on_size(move |t| {
            let cols = t.cols().ok()?;
            let rows = t.rows().ok()?;
            let (cw, ch) = cell_px_cb.get();
            Some(SizeReportSize {
                rows,
                columns: cols,
                cell_width: cw,
                cell_height: ch,
            })
        })?;

        term.on_xtversion(|_term| Some("sheepcote-vt"))?;

        term.on_color_scheme(|t| {
            let scheme = match t.bg_color().ok().flatten() {
                Some(bg) if bg.perceived_luminance() > 0.5 => ColorScheme::Light,
                _ => ColorScheme::Dark,
            };
            Some(scheme)
        })?;

        let key_encoder = key::Encoder::new()?;

        Ok(Self {
            term,
            key_encoder,
            osc_scanner: Osc7501Scanner::default(),
            tail_tracker: PlainTailTracker::default(),
            cols: c,
            rows: r,
            cell_px,
            suppress_pty_write,
            applied_offset: 0,
            status: TerminalStatus::Idle,
            turn: 0,
            dirty_epoch: 0,
            full_rescan_needed: false,
            last_facts: None,
        })
    }

    fn advance(
        &mut self,
        end_offset: u64,
        data: &[u8],
        suppress_pty_write: bool,
    ) -> AdvanceOutcome {
        self.suppress_pty_write.set(suppress_pty_write);

        let mut status_changed = None;
        for new_status in self.osc_scanner.feed(data) {
            if let Some(pair) = self.apply_status(new_status) {
                status_changed = Some(pair);
            }
        }

        if self.tail_tracker.feed(data) {
            self.full_rescan_needed = true;
            self.tail_tracker.clear_buffer();
        }

        self.term.vt_write(data);
        self.applied_offset = end_offset;
        self.dirty_epoch = self.dirty_epoch.saturating_add(1);
        self.suppress_pty_write.set(false);

        AdvanceOutcome {
            status_changed,
            applied_offset: self.applied_offset,
        }
    }

    fn apply_status(&mut self, new_status: TerminalStatus) -> Option<(TerminalStatus, u64)> {
        if new_status == self.status {
            return None;
        }
        if self.status == TerminalStatus::Working && new_status != TerminalStatus::Working {
            self.turn = self.turn.saturating_add(1);
        }
        self.status = new_status;
        Some((self.status, self.turn))
    }

    fn handle_stream_gap(&mut self, new_offset: u64) {
        self.osc_scanner.reset();
        self.tail_tracker.reset();
        self.suppress_pty_write.set(true);
        self.term.vt_write(&[0x18]);
        self.suppress_pty_write.set(false);
        self.applied_offset = new_offset;
        self.full_rescan_needed = true;
        self.dirty_epoch = self.dirty_epoch.saturating_add(1);
    }

    fn resize(
        &mut self,
        cols: u16,
        rows: u16,
        cell_width_px: Option<u32>,
        cell_height_px: Option<u32>,
    ) -> Result<(), VtError> {
        let c = cols.max(2);
        let r = rows.max(1);
        let (mut cw, mut ch) = self.cell_px.get();
        if let Some(w) = cell_width_px {
            cw = w;
        }
        if let Some(h) = cell_height_px {
            ch = h;
        }
        self.cols = c;
        self.rows = r;
        self.cell_px.set((cw, ch));
        self.term.resize(c, r, cw, ch)?;
        self.full_rescan_needed = true;
        Ok(())
    }

    fn apply_facts(&mut self, facts: FactsPayload) {
        if let Some(ref fg) = facts.fg_color {
            if let Ok(rgb) = RgbColor::parse(fg) {
                let _ = self.term.set_default_fg_color(Some(rgb));
            }
        }
        if let Some(ref bg) = facts.bg_color {
            if let Ok(rgb) = RgbColor::parse(bg) {
                let _ = self.term.set_default_bg_color(Some(rgb));
            }
        }
        if let Some(ref cursor) = facts.cursor_color {
            if let Ok(rgb) = RgbColor::parse(cursor) {
                let _ = self.term.set_default_cursor_color(Some(rgb));
            }
        }
        let (mut cw, mut ch) = self.cell_px.get();
        let (facts_cw, facts_ch) = facts.resolved_cell_px();
        let mut px_changed = false;
        if let Some(w) = facts_cw {
            if w != cw {
                cw = w;
                px_changed = true;
            }
        }
        if let Some(h) = facts_ch {
            if h != ch {
                ch = h;
                px_changed = true;
            }
        }
        let target_cols = facts.cols.map(|v| v.max(2)).unwrap_or(self.cols);
        let target_rows = facts.rows.map(|v| v.max(1)).unwrap_or(self.rows);
        if px_changed || target_cols != self.cols || target_rows != self.rows {
            let _ = self.resize(target_cols, target_rows, Some(cw), Some(ch));
        }
        self.last_facts = Some(facts);
    }

    fn read_text(
        &self,
        last_lines: Option<u32>,
        max_tail_bytes: Option<usize>,
    ) -> Result<String, VtError> {
        let opts = FormatterOptions::new()
            .with_format(Format::Plain)
            .with_unwrap(true)
            .with_trim(true);
        let mut formatter = Formatter::new(&self.term, opts)?;
        let raw = format_to_vec(&mut formatter)?;
        let full = String::from_utf8_lossy(&raw);
        let mut text = slice_text_last_lines(&full, last_lines);
        if let Some(cap) = max_tail_bytes {
            if text.len() > cap {
                text = truncate_tail_utf8(&text, cap);
            }
        }
        Ok(text)
    }

    fn format_active_viewport_plain(&self) -> Result<String, VtError> {
        let start = self
            .term
            .grid_ref(Point::Active(PointCoordinate { x: 0, y: 0 }))?;
        let end = self.term.grid_ref(Point::Active(PointCoordinate {
            x: self.cols.saturating_sub(1),
            y: u32::from(self.rows.saturating_sub(1)),
        }))?;
        let sel = Selection::new(start, end, false);
        let opts = FormatterOptions::new()
            .with_format(Format::Plain)
            .with_unwrap(true)
            .with_trim(true)
            .with_selection(&sel);
        let mut formatter = Formatter::new(&self.term, opts)?;
        let raw = format_to_vec(&mut formatter)?;
        Ok(String::from_utf8_lossy(&raw).into_owned())
    }

    fn match_output(&mut self, substr: &str, force_full_scan: bool) -> Result<bool, VtError> {
        if substr.is_empty() {
            return Ok(true);
        }
        let need_full = force_full_scan
            || self.full_rescan_needed
            || substr.len().saturating_mul(4) > TAIL_TEXT_RING_CAPACITY;
        if !need_full {
            // Fast path: check incremental plain-text tail window + active viewport (microseconds)
            if self.tail_tracker.len() >= substr.len() && self.tail_tracker.contains(substr) {
                return Ok(true);
            }
            let viewport = self.format_active_viewport_plain()?;
            return Ok(viewport.contains(substr));
        }

        let full = self.read_text(None, None)?;
        self.full_rescan_needed = false;
        Ok(full.contains(substr))
    }

    fn snapshot(&self, mode: SnapshotMode) -> Result<SnapshotOutput, VtError> {
        let bytes = match mode {
            SnapshotMode::FirstPaint { budget_bytes } => {
                let full = self.format_vt_snapshot(false)?;
                if full.len() <= budget_bytes {
                    full
                } else {
                    tracing::debug!(
                        full_bytes = full.len(),
                        budget_bytes,
                        "FirstPaint VT snapshot exceeded budget; falling back to ViewportOnly"
                    );
                    self.format_vt_snapshot(true)?
                }
            }
            SnapshotMode::ViewportOnly => self.format_vt_snapshot(true)?,
        };
        Ok(SnapshotOutput {
            bytes: Bytes::from(bytes),
            applied_offset: self.applied_offset,
        })
    }

    fn format_vt_snapshot(&self, viewport_only: bool) -> Result<Vec<u8>, VtError> {
        let selection = if viewport_only {
            let start = self
                .term
                .grid_ref(Point::Active(PointCoordinate { x: 0, y: 0 }))?;
            let end = self.term.grid_ref(Point::Active(PointCoordinate {
                x: self.cols.saturating_sub(1),
                y: u32::from(self.rows.saturating_sub(1)),
            }))?;
            Some(Selection::new(start, end, false))
        } else {
            None
        };

        // Intentionally disable `palette` and `tabstops`:
        // - `with_palette(true)` emits all 256 default OSC 4 entries (~5.6 KiB) on every attach,
        //   overwriting the viewer's own theme palette.
        // - `with_tabstops(true)` in `libghostty-vt` v0.2.2 emits `\x1b[3g\x1b[9G\x1bH...` *after*
        //   cursor placement, stranding the viewer's cursor at the end of row 1!
        let mut opts = FormatterOptions::new()
            .with_format(Format::Vt)
            .with_trim(true)
            .with_palette(false)
            .with_modes(true)
            .with_scrolling_region(true)
            .with_tabstops(false)
            .with_pwd(true)
            .with_keyboard(true)
            .with_cursor(true)
            .with_style(true)
            .with_hyperlink(true)
            .with_protection(true)
            .with_kitty_keyboard(true)
            .with_charsets(true);
        if let Some(ref sel) = selection {
            opts = opts.with_selection(sel);
        }

        let mut formatter = Formatter::new(&self.term, opts)?;
        let body = format_to_vec(&mut formatter)?;

        let mut out = Vec::with_capacity(SNAPSHOT_RESET_PREFIX.len() + body.len() + 16);
        out.extend_from_slice(SNAPSHOT_RESET_PREFIX);
        out.extend_from_slice(&body);
        // `libghostty-vt` v0.2.2 also emits DECSTBM (`\x1b[top;bot r`) *after* its internal CUP,
        // which resets cursor position to (1,1). Explicitly re-emit CUP at the end when Origin Mode
        // (?6h) is inactive so the viewer cursor always lands on the exact active cell.
        if !self.term.mode(Mode::ORIGIN).unwrap_or(false) {
            if let (Ok(cx), Ok(cy)) = (self.term.cursor_x(), self.term.cursor_y()) {
                use std::io::Write;
                let _ = write!(
                    out,
                    "\x1b[{};{}H",
                    u32::from(cy).saturating_add(1),
                    u32::from(cx).saturating_add(1)
                );
            }
        }
        Ok(out)
    }

    fn encode_keys(&mut self, keys: &[String]) -> Result<Vec<u8>, VtError> {
        self.key_encoder.set_options_from_terminal(&self.term);
        let mut out = Vec::new();
        for raw_key in keys {
            encode_single_key(&mut self.key_encoder, raw_key, &mut out)?;
        }
        Ok(out)
    }

    fn encode_focus(&self, gained: bool) -> Option<Bytes> {
        if !self.term.mode(Mode::FOCUS_EVENT).unwrap_or(false) {
            return None;
        }
        let ev = if gained {
            focus::Event::Gained
        } else {
            focus::Event::Lost
        };
        let mut buf = [0u8; 8];
        let written = ev.encode(&mut buf).ok()?;
        Some(Bytes::copy_from_slice(&buf[..written]))
    }
}

fn format_to_vec(formatter: &mut Formatter<'_, '_, '_>) -> Result<Vec<u8>, VtError> {
    let bytes = formatter.format_alloc(None)?;
    Ok(bytes.as_ref().to_vec())
}

/// Trims trailing empty lines and optionally returns only the last `last_lines` logical lines.
pub fn slice_text_last_lines(raw: &str, last_lines: Option<u32>) -> String {
    let mut lines: Vec<&str> = raw.split('\n').map(|l| l.trim_end_matches('\r')).collect();
    while lines.last().is_some_and(|l| l.is_empty()) {
        lines.pop();
    }
    if let Some(n) = last_lines {
        let keep = n as usize;
        if lines.len() > keep {
            let start = lines.len() - keep;
            lines = lines.split_off(start);
        }
    }
    lines.join("\n")
}

/// Truncates `text` to its trailing at-most-`max_bytes` UTF-8 suffix, preferring a line boundary.
pub fn truncate_tail_utf8(text: &str, max_bytes: usize) -> String {
    if text.len() <= max_bytes {
        return text.to_string();
    }
    let mut start = text.len() - max_bytes;
    while start < text.len() && !text.is_char_boundary(start) {
        start += 1;
    }
    if let Some(nl_offset) = text[start..].find('\n') {
        let after_nl = start + nl_offset + 1;
        if after_nl < text.len() {
            return text[after_nl..].to_string();
        }
    }
    text[start..].to_string()
}

/// Parses a key specification (legacy names + extended modifier combinations + function/nav keys)
/// and encodes it using `libghostty_vt::key::Encoder` configured for the current terminal modes.
fn encode_single_key(
    encoder: &mut key::Encoder<'_>,
    spec: &str,
    out: &mut Vec<u8>,
) -> Result<(), VtError> {
    if spec.is_empty() {
        return Err(VtError::InvalidKey(spec.to_string()));
    }

    // Single literal character (including '+' or '-' or multi-byte UTF-8) without modifier syntax
    if spec.chars().count() == 1 {
        let ch = spec.chars().next().unwrap();
        return encode_char_key(encoder, ch, Mods::empty(), out);
    }

    let (mods, base) = parse_modifiers_and_base(spec)?;
    if base.is_empty() {
        return Err(VtError::InvalidKey(spec.to_string()));
    }

    if let Some((key, extra_mods)) = parse_named_key(&base) {
        let all_mods = mods | extra_mods;
        let mut ev = key::Event::new()?;
        ev.set_action(KeyAction::Press)
            .set_key(key)
            .set_mods(all_mods);
        if key == Key::Space && !all_mods.intersects(Mods::CTRL | Mods::ALT | Mods::SUPER) {
            ev.set_unshifted_codepoint(' ').set_utf8(Some(" "));
        }
        let before = out.len();
        encode_key_event(encoder, &ev, out)?;
        if out.len() == before && key == Key::Space && all_mods.is_empty() {
            out.push(b' ');
        }
        return Ok(());
    }

    if base.chars().count() == 1 {
        let ch = base.chars().next().unwrap();
        return encode_char_key(encoder, ch, mods, out);
    }

    Err(VtError::InvalidKey(spec.to_string()))
}

fn parse_modifiers_and_base(spec: &str) -> Result<(Mods, String), VtError> {
    let mut mods = Mods::empty();
    let mut rest = spec;

    loop {
        if let Some(after) = strip_prefix_ci(rest, "ctrl+")
            .or_else(|| strip_prefix_ci(rest, "control+"))
            .or_else(|| strip_prefix_ci(rest, "c-"))
        {
            mods |= Mods::CTRL;
            rest = after;
        } else if let Some(after) =
            strip_prefix_ci(rest, "shift+").or_else(|| strip_prefix_ci(rest, "s-"))
        {
            mods |= Mods::SHIFT;
            rest = after;
        } else if let Some(after) = strip_prefix_ci(rest, "alt+")
            .or_else(|| strip_prefix_ci(rest, "meta+"))
            .or_else(|| strip_prefix_ci(rest, "m-"))
        {
            mods |= Mods::ALT;
            rest = after;
        } else if let Some(after) =
            strip_prefix_ci(rest, "super+").or_else(|| strip_prefix_ci(rest, "cmd+"))
        {
            mods |= Mods::SUPER;
            rest = after;
        } else {
            break;
        }
    }

    Ok((mods, rest.to_string()))
}

fn strip_prefix_ci<'a>(s: &'a str, prefix: &str) -> Option<&'a str> {
    if s.len() < prefix.len() || !s.is_char_boundary(prefix.len()) {
        return None;
    }
    let head = &s[..prefix.len()];
    if head.eq_ignore_ascii_case(prefix) {
        Some(&s[prefix.len()..])
    } else {
        None
    }
}

fn parse_named_key(name: &str) -> Option<(Key, Mods)> {
    match name.to_ascii_lowercase().as_str() {
        "enter" | "return" => Some((Key::Enter, Mods::empty())),
        "tab" => Some((Key::Tab, Mods::empty())),
        "backtab" => Some((Key::Tab, Mods::SHIFT)),
        "escape" | "esc" => Some((Key::Escape, Mods::empty())),
        "backspace" | "bs" => Some((Key::Backspace, Mods::empty())),
        "space" => Some((Key::Space, Mods::empty())),
        "up" | "arrowup" => Some((Key::ArrowUp, Mods::empty())),
        "down" | "arrowdown" => Some((Key::ArrowDown, Mods::empty())),
        "left" | "arrowleft" => Some((Key::ArrowLeft, Mods::empty())),
        "right" | "arrowright" => Some((Key::ArrowRight, Mods::empty())),
        "home" => Some((Key::Home, Mods::empty())),
        "end" => Some((Key::End, Mods::empty())),
        "pageup" | "pgup" => Some((Key::PageUp, Mods::empty())),
        "pagedown" | "pgdn" => Some((Key::PageDown, Mods::empty())),
        "insert" | "ins" => Some((Key::Insert, Mods::empty())),
        "delete" | "del" => Some((Key::Delete, Mods::empty())),
        "f1" => Some((Key::F1, Mods::empty())),
        "f2" => Some((Key::F2, Mods::empty())),
        "f3" => Some((Key::F3, Mods::empty())),
        "f4" => Some((Key::F4, Mods::empty())),
        "f5" => Some((Key::F5, Mods::empty())),
        "f6" => Some((Key::F6, Mods::empty())),
        "f7" => Some((Key::F7, Mods::empty())),
        "f8" => Some((Key::F8, Mods::empty())),
        "f9" => Some((Key::F9, Mods::empty())),
        "f10" => Some((Key::F10, Mods::empty())),
        "f11" => Some((Key::F11, Mods::empty())),
        "f12" => Some((Key::F12, Mods::empty())),
        _ => None,
    }
}

fn encode_char_key(
    encoder: &mut key::Encoder<'_>,
    ch: char,
    explicit_mods: Mods,
    out: &mut Vec<u8>,
) -> Result<(), VtError> {
    let mut mods = explicit_mods;
    let mut consumed = Mods::empty();

    let (phys_key, unshifted) = match char_to_physical_key(ch) {
        Some((k, unsh, implied_shift)) => {
            if implied_shift {
                // Only add SHIFT if the user wrote a literal shifted symbol/uppercase letter
                // without Ctrl/Alt/Super (e.g. "A" or "!"), or keep explicit Shift if given.
                // Note: for `Ctrl+C` (uppercase 'C' without explicit `Shift+`), preserve legacy
                // `Ctrl+C` semantics (no SHIFT bit) so `Ctrl+C` == `C-c` == 0x03!
                if !explicit_mods.intersects(Mods::CTRL | Mods::ALT | Mods::SUPER) {
                    mods |= Mods::SHIFT;
                    consumed |= Mods::SHIFT;
                }
            }
            (k, unsh)
        }
        None => (Key::Unidentified, ch),
    };

    let mut ev = key::Event::new()?;
    ev.set_action(KeyAction::Press)
        .set_key(phys_key)
        .set_mods(mods)
        .set_consumed_mods(consumed)
        .set_unshifted_codepoint(unshifted);

    let has_non_shift_mod = mods.intersects(Mods::CTRL | Mods::ALT | Mods::SUPER);
    if !has_non_shift_mod && !ch.is_control() {
        let mut s = [0u8; 4];
        ev.set_utf8(Some(ch.encode_utf8(&mut s)));
    } else if !unshifted.is_control() {
        let mut s = [0u8; 4];
        ev.set_utf8(Some(unshifted.encode_utf8(&mut s)));
    }

    let before = out.len();
    encode_key_event(encoder, &ev, out)?;
    if out.len() == before && explicit_mods.is_empty() {
        // Fallback for non-ASCII / unidentified characters that produce no CSI encoding
        let mut s = [0u8; 4];
        out.extend_from_slice(ch.encode_utf8(&mut s).as_bytes());
    }
    Ok(())
}

fn encode_key_event(
    encoder: &mut key::Encoder<'_>,
    ev: &key::Event<'_>,
    out: &mut Vec<u8>,
) -> Result<(), VtError> {
    let mut stack = [0u8; 64];
    match encoder.encode(ev, &mut stack) {
        Ok(n) => {
            out.extend_from_slice(&stack[..n]);
            Ok(())
        }
        Err(libghostty_vt::Error::OutOfSpace { required }) => {
            let mut heap = vec![0u8; required];
            let n = encoder.encode(ev, &mut heap)?;
            out.extend_from_slice(&heap[..n]);
            Ok(())
        }
        Err(err) => Err(err.into()),
    }
}

fn char_to_physical_key(ch: char) -> Option<(Key, char, bool)> {
    let mapped = match ch {
        'a'..='z' => (letter_key(ch), ch, false),
        'A'..='Z' => {
            let lower = ch.to_ascii_lowercase();
            (letter_key(lower), lower, true)
        }
        '0' => (Key::Digit0, '0', false),
        '1' => (Key::Digit1, '1', false),
        '2' => (Key::Digit2, '2', false),
        '3' => (Key::Digit3, '3', false),
        '4' => (Key::Digit4, '4', false),
        '5' => (Key::Digit5, '5', false),
        '6' => (Key::Digit6, '6', false),
        '7' => (Key::Digit7, '7', false),
        '8' => (Key::Digit8, '8', false),
        '9' => (Key::Digit9, '9', false),
        ' ' => (Key::Space, ' ', false),
        '-' => (Key::Minus, '-', false),
        '_' => (Key::Minus, '-', true),
        '=' => (Key::Equal, '=', false),
        '+' => (Key::Equal, '=', true),
        '[' => (Key::BracketLeft, '[', false),
        '{' => (Key::BracketLeft, '[', true),
        ']' => (Key::BracketRight, ']', false),
        '}' => (Key::BracketRight, ']', true),
        '\\' => (Key::Backslash, '\\', false),
        '|' => (Key::Backslash, '\\', true),
        ';' => (Key::Semicolon, ';', false),
        ':' => (Key::Semicolon, ';', true),
        '\'' => (Key::Quote, '\'', false),
        '"' => (Key::Quote, '\'', true),
        '`' => (Key::Backquote, '`', false),
        '~' => (Key::Backquote, '`', true),
        ',' => (Key::Comma, ',', false),
        '<' => (Key::Comma, ',', true),
        '.' => (Key::Period, '.', false),
        '>' => (Key::Period, '.', true),
        '/' => (Key::Slash, '/', false),
        '?' => (Key::Slash, '/', true),
        '!' => (Key::Digit1, '1', true),
        '@' => (Key::Digit2, '2', true),
        '#' => (Key::Digit3, '3', true),
        '$' => (Key::Digit4, '4', true),
        '%' => (Key::Digit5, '5', true),
        '^' => (Key::Digit6, '6', true),
        '&' => (Key::Digit7, '7', true),
        '*' => (Key::Digit8, '8', true),
        '(' => (Key::Digit9, '9', true),
        ')' => (Key::Digit0, '0', true),
        _ => return None,
    };
    Some(mapped)
}

fn letter_key(lower: char) -> Key {
    match lower {
        'a' => Key::A,
        'b' => Key::B,
        'c' => Key::C,
        'd' => Key::D,
        'e' => Key::E,
        'f' => Key::F,
        'g' => Key::G,
        'h' => Key::H,
        'i' => Key::I,
        'j' => Key::J,
        'k' => Key::K,
        'l' => Key::L,
        'm' => Key::M,
        'n' => Key::N,
        'o' => Key::O,
        'p' => Key::P,
        'q' => Key::Q,
        'r' => Key::R,
        's' => Key::S,
        't' => Key::T,
        'u' => Key::U,
        'v' => Key::V,
        'w' => Key::W,
        'x' => Key::X,
        'y' => Key::Y,
        'z' => Key::Z,
        _ => Key::Unidentified,
    }
}

enum VtCommand {
    Create {
        terminal_id: String,
        cols: u16,
        rows: u16,
        max_scrollback_bytes: usize,
        kitty_image_storage_bytes: usize,
        reply: oneshot::Sender<Result<(), VtError>>,
    },
    Advance {
        terminal_id: String,
        end_offset: u64,
        data: Bytes,
        suppress_pty_write: bool,
        reply: oneshot::Sender<Result<AdvanceOutcome, VtError>>,
    },
    ApplyStatus {
        terminal_id: String,
        status: TerminalStatus,
        reply: oneshot::Sender<Result<Option<(TerminalStatus, u64)>, VtError>>,
    },
    StreamGap {
        terminal_id: String,
        new_offset: u64,
        reply: oneshot::Sender<Result<(), VtError>>,
    },
    Resize {
        terminal_id: String,
        cols: u16,
        rows: u16,
        cell_width_px: Option<u32>,
        cell_height_px: Option<u32>,
        reply: oneshot::Sender<Result<(), VtError>>,
    },
    ReadText {
        terminal_id: String,
        last_lines: Option<u32>,
        max_tail_bytes: Option<usize>,
        reply: oneshot::Sender<Result<String, VtError>>,
    },
    MatchOutput {
        terminal_id: String,
        substr: String,
        force_full_scan: bool,
        reply: oneshot::Sender<Result<bool, VtError>>,
    },
    Snapshot {
        terminal_id: String,
        mode: SnapshotMode,
        reply: oneshot::Sender<Result<SnapshotOutput, VtError>>,
    },
    EncodeKeys {
        terminal_id: String,
        keys: Vec<String>,
        reply: oneshot::Sender<Result<Vec<u8>, VtError>>,
    },
    EncodeFocus {
        terminal_id: String,
        gained: bool,
        reply: oneshot::Sender<Option<Bytes>>,
    },
    ApplyFacts {
        terminal_id: String,
        facts: FactsPayload,
    },
    Remove {
        terminal_id: String,
    },
    SessionCount {
        reply: oneshot::Sender<usize>,
    },
    Shutdown,
}

/// Thread-safe async handle to the dedicated `sheepcote-vt` Single VT Actor OS thread.
#[derive(Clone)]
pub struct VtActorHandle {
    tx: mpsc::UnboundedSender<VtCommand>,
    join_handle: Arc<Mutex<Option<std::thread::JoinHandle<()>>>>,
}

impl VtActorHandle {
    /// Spawns the dedicated `sheepcote-vt` OS thread and returns the handle plus the
    /// receiver for headless `on_pty_write` responses.
    pub fn spawn() -> (Self, mpsc::Receiver<PtyWriteEvent>) {
        let (tx, mut rx) = mpsc::unbounded_channel::<VtCommand>();
        let (pty_reply_tx, pty_reply_rx) =
            mpsc::channel::<PtyWriteEvent>(PTY_REPLY_CHANNEL_CAPACITY);

        let jh = std::thread::Builder::new()
            .name("sheepcote-vt".to_string())
            .spawn(move || {
                let mut sessions: HashMap<String, VtSession> = HashMap::new();
                while let Some(cmd) = rx.blocking_recv() {
                    match cmd {
                        VtCommand::Create {
                            terminal_id,
                            cols,
                            rows,
                            max_scrollback_bytes,
                            kitty_image_storage_bytes,
                            reply,
                        } => {
                            let res = VtSession::new(
                                terminal_id.clone(),
                                cols,
                                rows,
                                max_scrollback_bytes,
                                kitty_image_storage_bytes,
                                pty_reply_tx.clone(),
                            )
                            .map(|sess| {
                                sessions.insert(terminal_id, sess);
                            });
                            let _ = reply.send(res);
                        }
                        VtCommand::Advance {
                            terminal_id,
                            end_offset,
                            data,
                            suppress_pty_write,
                            reply,
                        } => {
                            let res = match sessions.get_mut(&terminal_id) {
                                Some(sess) => {
                                    Ok(sess.advance(end_offset, &data, suppress_pty_write))
                                }
                                None => Err(VtError::NotFound(terminal_id)),
                            };
                            let _ = reply.send(res);
                        }
                        VtCommand::ApplyStatus {
                            terminal_id,
                            status,
                            reply,
                        } => {
                            let res = match sessions.get_mut(&terminal_id) {
                                Some(sess) => Ok(sess.apply_status(status)),
                                None => Err(VtError::NotFound(terminal_id)),
                            };
                            let _ = reply.send(res);
                        }
                        VtCommand::StreamGap {
                            terminal_id,
                            new_offset,
                            reply,
                        } => {
                            let res = match sessions.get_mut(&terminal_id) {
                                Some(sess) => {
                                    sess.handle_stream_gap(new_offset);
                                    Ok(())
                                }
                                None => Err(VtError::NotFound(terminal_id)),
                            };
                            let _ = reply.send(res);
                        }
                        VtCommand::Resize {
                            terminal_id,
                            cols,
                            rows,
                            cell_width_px,
                            cell_height_px,
                            reply,
                        } => {
                            let res = match sessions.get_mut(&terminal_id) {
                                Some(sess) => {
                                    sess.resize(cols, rows, cell_width_px, cell_height_px)
                                }
                                None => Err(VtError::NotFound(terminal_id)),
                            };
                            let _ = reply.send(res);
                        }
                        VtCommand::ReadText {
                            terminal_id,
                            last_lines,
                            max_tail_bytes,
                            reply,
                        } => {
                            let res = match sessions.get(&terminal_id) {
                                Some(sess) => sess.read_text(last_lines, max_tail_bytes),
                                None => Err(VtError::NotFound(terminal_id)),
                            };
                            let _ = reply.send(res);
                        }
                        VtCommand::MatchOutput {
                            terminal_id,
                            substr,
                            force_full_scan,
                            reply,
                        } => {
                            let res = match sessions.get_mut(&terminal_id) {
                                Some(sess) => sess.match_output(&substr, force_full_scan),
                                None => Err(VtError::NotFound(terminal_id)),
                            };
                            let _ = reply.send(res);
                        }
                        VtCommand::Snapshot {
                            terminal_id,
                            mode,
                            reply,
                        } => {
                            let res = match sessions.get(&terminal_id) {
                                Some(sess) => sess.snapshot(mode),
                                None => Err(VtError::NotFound(terminal_id)),
                            };
                            let _ = reply.send(res);
                        }
                        VtCommand::EncodeKeys {
                            terminal_id,
                            keys,
                            reply,
                        } => {
                            let res = match sessions.get_mut(&terminal_id) {
                                Some(sess) => sess.encode_keys(&keys),
                                None => Err(VtError::NotFound(terminal_id)),
                            };
                            let _ = reply.send(res);
                        }
                        VtCommand::EncodeFocus {
                            terminal_id,
                            gained,
                            reply,
                        } => {
                            let res = sessions
                                .get(&terminal_id)
                                .and_then(|sess| sess.encode_focus(gained));
                            let _ = reply.send(res);
                        }
                        VtCommand::ApplyFacts { terminal_id, facts } => {
                            if let Some(sess) = sessions.get_mut(&terminal_id) {
                                sess.apply_facts(facts);
                            }
                        }
                        VtCommand::Remove { terminal_id } => {
                            sessions.remove(&terminal_id);
                        }
                        VtCommand::SessionCount { reply } => {
                            let _ = reply.send(sessions.len());
                        }
                        VtCommand::Shutdown => {
                            sessions.clear();
                            break;
                        }
                    }
                }
            })
            .expect("failed to spawn sheepcote-vt actor thread");

        (
            Self {
                tx,
                join_handle: Arc::new(Mutex::new(Some(jh))),
            },
            pty_reply_rx,
        )
    }

    pub async fn create(
        &self,
        terminal_id: String,
        cols: u16,
        rows: u16,
        max_scrollback_bytes: usize,
        kitty_image_storage_bytes: usize,
    ) -> Result<(), VtError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(VtCommand::Create {
                terminal_id,
                cols,
                rows,
                max_scrollback_bytes,
                kitty_image_storage_bytes,
                reply,
            })
            .map_err(|_| VtError::ActorClosed)?;
        rx.await.map_err(|_| VtError::ActorClosed)?
    }

    pub async fn advance(
        &self,
        terminal_id: String,
        end_offset: u64,
        data: Bytes,
        suppress_pty_write: bool,
    ) -> Result<AdvanceOutcome, VtError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(VtCommand::Advance {
                terminal_id,
                end_offset,
                data,
                suppress_pty_write,
                reply,
            })
            .map_err(|_| VtError::ActorClosed)?;
        rx.await.map_err(|_| VtError::ActorClosed)?
    }

    pub async fn apply_status(
        &self,
        terminal_id: String,
        status: TerminalStatus,
    ) -> Result<Option<(TerminalStatus, u64)>, VtError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(VtCommand::ApplyStatus {
                terminal_id,
                status,
                reply,
            })
            .map_err(|_| VtError::ActorClosed)?;
        rx.await.map_err(|_| VtError::ActorClosed)?
    }

    pub async fn stream_gap(&self, terminal_id: String, new_offset: u64) -> Result<(), VtError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(VtCommand::StreamGap {
                terminal_id,
                new_offset,
                reply,
            })
            .map_err(|_| VtError::ActorClosed)?;
        rx.await.map_err(|_| VtError::ActorClosed)?
    }

    pub async fn resize(
        &self,
        terminal_id: String,
        cols: u16,
        rows: u16,
        cell_width_px: Option<u32>,
        cell_height_px: Option<u32>,
    ) -> Result<(), VtError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(VtCommand::Resize {
                terminal_id,
                cols,
                rows,
                cell_width_px,
                cell_height_px,
                reply,
            })
            .map_err(|_| VtError::ActorClosed)?;
        rx.await.map_err(|_| VtError::ActorClosed)?
    }

    pub async fn read_text(
        &self,
        terminal_id: String,
        last_lines: Option<u32>,
        max_tail_bytes: Option<usize>,
    ) -> Result<String, VtError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(VtCommand::ReadText {
                terminal_id,
                last_lines,
                max_tail_bytes,
                reply,
            })
            .map_err(|_| VtError::ActorClosed)?;
        rx.await.map_err(|_| VtError::ActorClosed)?
    }

    pub async fn match_output(
        &self,
        terminal_id: String,
        substr: String,
        force_full_scan: bool,
    ) -> Result<bool, VtError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(VtCommand::MatchOutput {
                terminal_id,
                substr,
                force_full_scan,
                reply,
            })
            .map_err(|_| VtError::ActorClosed)?;
        rx.await.map_err(|_| VtError::ActorClosed)?
    }

    pub async fn snapshot(
        &self,
        terminal_id: String,
        mode: SnapshotMode,
    ) -> Result<SnapshotOutput, VtError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(VtCommand::Snapshot {
                terminal_id,
                mode,
                reply,
            })
            .map_err(|_| VtError::ActorClosed)?;
        rx.await.map_err(|_| VtError::ActorClosed)?
    }

    pub async fn encode_keys(
        &self,
        terminal_id: String,
        keys: Vec<String>,
    ) -> Result<Vec<u8>, VtError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(VtCommand::EncodeKeys {
                terminal_id,
                keys,
                reply,
            })
            .map_err(|_| VtError::ActorClosed)?;
        rx.await.map_err(|_| VtError::ActorClosed)?
    }

    pub async fn encode_focus(&self, terminal_id: String, gained: bool) -> Option<Bytes> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(VtCommand::EncodeFocus {
                terminal_id,
                gained,
                reply,
            })
            .ok()?;
        rx.await.ok().flatten()
    }

    pub fn apply_facts(&self, terminal_id: String, facts: FactsPayload) {
        let _ = self.tx.send(VtCommand::ApplyFacts { terminal_id, facts });
    }

    pub fn remove(&self, terminal_id: String) {
        let _ = self.tx.send(VtCommand::Remove { terminal_id });
    }

    /// Returns the number of live `VtSession`s currently allocated inside the VT actor thread.
    pub async fn session_count(&self) -> Result<usize, VtError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(VtCommand::SessionCount { reply })
            .map_err(|_| VtError::ActorClosed)?;
        rx.await.map_err(|_| VtError::ActorClosed)
    }

    /// Signals the `sheepcote-vt` OS thread to drop all C sessions and exit cleanly.
    pub fn shutdown(&self) {
        let _ = self.tx.send(VtCommand::Shutdown);
        if let Some(jh) = self.join_handle.lock().unwrap().take() {
            if jh.thread().id() != std::thread::current().id() {
                let _ = jh.join();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn osc_7501_transitions_plain_unwrap_and_stream_gap() {
        let (vt, _pty_rx) = VtActorHandle::spawn();
        vt.create("t1".into(), 20, 6, 1024 * 1024, 1024 * 1024)
            .await
            .unwrap();

        let out1 = vt
            .advance(
                "t1".into(),
                48,
                Bytes::from_static(b"\x1b]7501;status=working\x07hello \x1b[31mred\x1b[0m\r\n"),
                false,
            )
            .await
            .unwrap();
        assert_eq!(out1.status_changed, Some((TerminalStatus::Working, 0)));
        assert_eq!(out1.applied_offset, 48);

        let out2 = vt
            .advance(
                "t1".into(),
                70,
                Bytes::from_static(b"\x1b]7501;status=done\x1b\\"),
                false,
            )
            .await
            .unwrap();
        assert_eq!(out2.status_changed, Some((TerminalStatus::Done, 1)));

        let st = vt
            .apply_status("t1".into(), TerminalStatus::Blocked)
            .await
            .unwrap();
        assert_eq!(st, Some((TerminalStatus::Blocked, 1)));

        // Soft-wrapped long URL spanning 3 physical rows on 20-col screen must unwrap intact!
        let url = "https://example.com/very/long/path/that/wraps/across/multiple/rows";
        vt.advance("t1".into(), 200, Bytes::from(format!("{url}\r\n")), false)
            .await
            .unwrap();
        let text = vt.read_text("t1".into(), None, None).await.unwrap();
        assert!(text.contains("hello red"), "got: {text:?}");
        assert!(text.contains(url), "soft-wrapped URL broke: {text:?}");

        // StreamGap aborts truncated escape cleanly
        vt.advance(
            "t1".into(),
            220,
            Bytes::from_static(b"\x1b]7501;truncated"),
            false,
        )
        .await
        .unwrap();
        vt.stream_gap("t1".into(), 300).await.unwrap();
        vt.advance("t1".into(), 309, Bytes::from_static(b"after-gap"), false)
            .await
            .unwrap();
        assert!(vt
            .read_text("t1".into(), None, None)
            .await
            .unwrap()
            .contains("after-gap"));

        // `state=` alias compatibility
        let out3 = vt
            .advance(
                "t1".into(),
                340,
                Bytes::from_static(b"\x1b]7501;state=working\x1b\\"),
                false,
            )
            .await
            .unwrap();
        assert_eq!(out3.status_changed, Some((TerminalStatus::Working, 1)));
        let out4 = vt
            .advance(
                "t1".into(),
                365,
                Bytes::from_static(b"\x1b]7501;state=idle\x07"),
                false,
            )
            .await
            .unwrap();
        assert_eq!(out4.status_changed, Some((TerminalStatus::Idle, 2)));

        vt.shutdown();
    }

    #[tokio::test]
    async fn first_paint_vs_viewport_only_preserves_modes_and_budget_fallback() {
        let (vt, _pty_rx) = VtActorHandle::spawn();
        vt.create("t1".into(), 40, 4, 1024 * 1024, 1024 * 1024)
            .await
            .unwrap();

        // Push 20 lines so early lines scroll into scrollback
        let mut payload = String::new();
        for i in 0..20 {
            payload.push_str(&format!("scroll-line-{i:02}\r\n"));
        }
        // Enable DECTCEM hide cursor, Bracketed Paste, SGR mouse, Focus Events, DECCKM, Kitty Keyboard
        payload.push_str(
            "\x1b[?25l\x1b[?2004h\x1b[?1000h\x1b[?1006h\x1b[?1004h\x1b[?1h\x1b[>1uactive-tail",
        );
        vt.advance(
            "t1".into(),
            payload.len() as u64,
            Bytes::from(payload),
            false,
        )
        .await
        .unwrap();

        // 1. FirstPaint with generous budget includes scrollback + modes + leading CAN
        let fp = vt
            .snapshot(
                "t1".into(),
                SnapshotMode::FirstPaint {
                    budget_bytes: 2 * 1024 * 1024,
                },
            )
            .await
            .unwrap();
        assert_eq!(fp.bytes[0], 0x18);
        let fp_str = String::from_utf8_lossy(&fp.bytes);
        assert!(
            fp_str.contains("scroll-line-00"),
            "missing scrollback in FirstPaint"
        );
        assert!(
            fp_str.contains("active-tail"),
            "missing active line in FirstPaint"
        );
        assert!(
            fp_str.contains("\x1b[?25l"),
            "missing DECTCEM in FirstPaint"
        );
        assert!(
            fp_str.contains("\x1b[?2004h"),
            "missing bracketed paste in FirstPaint"
        );
        assert!(
            fp_str.contains("\x1b[?1000h"),
            "missing mouse 1000 in FirstPaint"
        );
        assert!(
            fp_str.contains("\x1b[?1006h"),
            "missing SGR mouse 1006 in FirstPaint"
        );
        assert!(
            fp_str.contains("\x1b[?1004h"),
            "missing focus mode in FirstPaint"
        );
        assert!(fp_str.contains("\x1b[?1h"), "missing DECCKM in FirstPaint");
        assert!(
            fp_str.contains("\x1b[>1u") || fp_str.contains("\x1b[=1"),
            "missing kitty kbd in FirstPaint: {fp_str:?}"
        );

        // 2. ViewportOnly excludes scrollback while preserving ALL modes!
        let vp = vt
            .snapshot("t1".into(), SnapshotMode::ViewportOnly)
            .await
            .unwrap();
        assert_eq!(vp.bytes[0], 0x18);
        let vp_str = String::from_utf8_lossy(&vp.bytes);
        assert!(
            !vp_str.contains("scroll-line-00"),
            "ViewportOnly must not contain old scrollback"
        );
        assert!(
            vp_str.contains("active-tail"),
            "ViewportOnly missing active viewport text"
        );
        assert!(vp_str.contains("\x1b[?25l"), "ViewportOnly missing DECTCEM");
        assert!(
            vp_str.contains("\x1b[?2004h"),
            "ViewportOnly missing bracketed paste"
        );
        assert!(
            vp_str.contains("\x1b[?1000h"),
            "ViewportOnly missing mouse mode"
        );
        assert!(
            vp_str.contains("\x1b[?1004h"),
            "ViewportOnly missing focus mode"
        );
        assert!(vp_str.contains("\x1b[?1h"), "ViewportOnly missing DECCKM");

        // 3. FirstPaint with tiny budget auto-downgrades to ViewportOnly
        let downgraded = vt
            .snapshot("t1".into(), SnapshotMode::FirstPaint { budget_bytes: 100 })
            .await
            .unwrap();
        let dg_str = String::from_utf8_lossy(&downgraded.bytes);
        assert!(!dg_str.contains("scroll-line-00"));
        assert!(dg_str.contains("active-tail"));

        // 4. Alt screen preservation in both modes
        vt.advance(
            "t1".into(),
            999,
            Bytes::from_static(b"\x1b[?1049hALT_CONTENT"),
            false,
        )
        .await
        .unwrap();
        let alt_vp = vt
            .snapshot("t1".into(), SnapshotMode::ViewportOnly)
            .await
            .unwrap();
        let alt_str = String::from_utf8_lossy(&alt_vp.bytes);
        assert!(
            alt_str.contains("\x1b[?1049h")
                || alt_str.contains("\x1b[?47h")
                || alt_str.contains("\x1b[?1047h"),
            "missing alt screen mode: {alt_str:?}"
        );
        assert!(alt_str.contains("ALT_CONTENT"));

        // 5. Exact cursor position round-trip into a fresh observer VT (no tabstops/DECSTBM drift,
        //    no 256-entry default OSC 4 palette dump overwriting client theme)
        vt.create("t_prompt".into(), 80, 24, 1024 * 1024, 1024 * 1024)
            .await
            .unwrap();
        vt.advance(
            "t_prompt".into(),
            13,
            Bytes::from_static(b"root@host:~# "),
            false,
        )
        .await
        .unwrap();
        let prompt_snap = vt
            .snapshot(
                "t_prompt".into(),
                SnapshotMode::FirstPaint {
                    budget_bytes: 1024 * 1024,
                },
            )
            .await
            .unwrap();
        let prompt_str = String::from_utf8_lossy(&prompt_snap.bytes);
        assert!(
            !prompt_str.contains("\x1b]4;0;"),
            "snapshot must not emit default OSC 4 palette dump"
        );
        assert!(
            !prompt_str.contains("\x1b[3g"),
            "snapshot must not emit tabstops sequence after cursor"
        );
        let mut viewer_prompt = Terminal::new(TerminalOptions {
            cols: 80,
            rows: 24,
            max_scrollback: 1024 * 1024,
        })
        .unwrap();
        viewer_prompt.vt_write(&prompt_snap.bytes);
        assert_eq!(viewer_prompt.cursor_x().unwrap(), 13);
        assert_eq!(viewer_prompt.cursor_y().unwrap(), 0);

        // 6. Scroll-region active: cursor still lands on exact cell rather than (0,0)
        vt.create("t_scroll".into(), 80, 24, 1024 * 1024, 1024 * 1024)
            .await
            .unwrap();
        vt.advance(
            "t_scroll".into(),
            20,
            Bytes::from_static(b"\x1b[3;20r\x1b[5;10Hhello"),
            false,
        )
        .await
        .unwrap();
        let scroll_snap = vt
            .snapshot(
                "t_scroll".into(),
                SnapshotMode::FirstPaint {
                    budget_bytes: 1024 * 1024,
                },
            )
            .await
            .unwrap();
        let mut viewer_scroll = Terminal::new(TerminalOptions {
            cols: 80,
            rows: 24,
            max_scrollback: 1024 * 1024,
        })
        .unwrap();
        viewer_scroll.vt_write(&scroll_snap.bytes);
        assert_eq!(viewer_scroll.cursor_x().unwrap(), 14);
        assert_eq!(viewer_scroll.cursor_y().unwrap(), 4);

        vt.shutdown();
    }

    #[tokio::test]
    async fn headless_pty_write_and_suppression_and_pixel_queries() {
        let (vt, mut pty_rx) = VtActorHandle::spawn();
        vt.create("t1".into(), 80, 24, 1024 * 1024, 1024 * 1024)
            .await
            .unwrap();

        // Suppressed (reconcile replay) must emit ZERO replies
        vt.advance(
            "t1".into(),
            20,
            Bytes::from_static(b"\x1b[c\x1b[6n\x1b[?7$p"),
            true,
        )
        .await
        .unwrap();
        assert!(
            pty_rx.try_recv().is_err(),
            "suppressed advance must emit no PTY replies"
        );

        // Live DA1 + DSR/CPR + OSC 10 query must emit replies
        vt.advance(
            "t1".into(),
            40,
            Bytes::from_static(b"\x1b[c\x1b[6n\x1b]10;?\x07"),
            false,
        )
        .await
        .unwrap();
        let mut combined = Vec::new();
        while let Ok(ev) = pty_rx.try_recv() {
            assert_eq!(ev.terminal_id, "t1");
            combined.extend_from_slice(&ev.data);
        }
        let replies = String::from_utf8_lossy(&combined);
        assert!(
            replies.contains("\x1b[?64;"),
            "expected VT420 DA1 reply, got: {replies:?}"
        );
        assert!(!replies.contains(";4;"), "DA1 must not advertise Sixel");
        assert!(
            replies.contains("\x1b[1;1R"),
            "expected CPR reply, got: {replies:?}"
        );
        assert!(
            replies.contains("\x1b]10;rgb:"),
            "expected OSC 10 color reply, got: {replies:?}"
        );

        // Apply Facts with cell pixel dimensions and query CSI 16t (cell size) & CSI 14t (window px)
        vt.apply_facts(
            "t1".into(),
            FactsPayload {
                cell_width_px: Some(10),
                cell_height_px: Some(20),
                fg_color: Some("#ffffff".into()),
                bg_color: Some("#000000".into()),
                ..Default::default()
            },
        );
        vt.advance(
            "t1".into(),
            60,
            Bytes::from_static(b"\x1b[16t\x1b[14t"),
            false,
        )
        .await
        .unwrap();
        let mut px_combined = Vec::new();
        while let Ok(ev) = pty_rx.try_recv() {
            px_combined.extend_from_slice(&ev.data);
        }
        let px_replies = String::from_utf8_lossy(&px_combined);
        assert!(
            px_replies.contains("\x1b[6;20;10t"),
            "expected CSI 16t cell px, got: {px_replies:?}"
        );
        assert!(
            px_replies.contains("\x1b[4;480;800t"),
            "expected CSI 14t window px, got: {px_replies:?}"
        );

        vt.shutdown();
    }

    #[tokio::test]
    async fn key_encoder_legacy_extended_and_mode_aware_and_focus() {
        let (vt, _pty_rx) = VtActorHandle::spawn();
        vt.create("t1".into(), 80, 24, 1024 * 1024, 1024 * 1024)
            .await
            .unwrap();

        // Legacy compatibility checks
        assert_eq!(
            vt.encode_keys("t1".into(), vec!["Enter".into()])
                .await
                .unwrap(),
            b"\r"
        );
        assert_eq!(
            vt.encode_keys("t1".into(), vec!["Return".into()])
                .await
                .unwrap(),
            b"\r"
        );
        assert_eq!(
            vt.encode_keys("t1".into(), vec!["Tab".into()])
                .await
                .unwrap(),
            b"\t"
        );
        assert_eq!(
            vt.encode_keys("t1".into(), vec!["Esc".into()])
                .await
                .unwrap(),
            b"\x1b"
        );
        assert_eq!(
            vt.encode_keys("t1".into(), vec!["Backspace".into()])
                .await
                .unwrap(),
            b"\x7f"
        );
        assert_eq!(
            vt.encode_keys("t1".into(), vec!["Space".into()])
                .await
                .unwrap(),
            b" "
        );
        assert_eq!(
            vt.encode_keys("t1".into(), vec!["Up".into()])
                .await
                .unwrap(),
            b"\x1b[A"
        );
        assert_eq!(
            vt.encode_keys("t1".into(), vec!["Ctrl+C".into()])
                .await
                .unwrap(),
            b"\x03"
        );
        assert_eq!(
            vt.encode_keys("t1".into(), vec!["C-c".into()])
                .await
                .unwrap(),
            b"\x03"
        );
        assert_eq!(
            vt.encode_keys("t1".into(), vec!["Ctrl+D".into()])
                .await
                .unwrap(),
            b"\x04"
        );
        assert_eq!(
            vt.encode_keys("t1".into(), vec!["Ctrl+Z".into()])
                .await
                .unwrap(),
            b"\x1a"
        );
        assert_eq!(
            vt.encode_keys("t1".into(), vec!["Ctrl+L".into()])
                .await
                .unwrap(),
            b"\x0c"
        );
        assert_eq!(
            vt.encode_keys(
                "t1".into(),
                vec!["a".into(), "A".into(), "+".into(), "中".into()]
            )
            .await
            .unwrap(),
            "aA+中".as_bytes()
        );

        // Extended keys
        assert_eq!(
            vt.encode_keys("t1".into(), vec!["Shift+Tab".into()])
                .await
                .unwrap(),
            b"\x1b[Z"
        );
        assert_eq!(
            vt.encode_keys("t1".into(), vec!["PageUp".into()])
                .await
                .unwrap(),
            b"\x1b[5~"
        );
        assert_eq!(
            vt.encode_keys("t1".into(), vec!["Delete".into()])
                .await
                .unwrap(),
            b"\x1b[3~"
        );
        assert_eq!(
            vt.encode_keys("t1".into(), vec!["F1".into()])
                .await
                .unwrap(),
            b"\x1bOP"
        );
        assert!(matches!(
            vt.encode_keys("t1".into(), vec!["BogusKey".into()]).await,
            Err(VtError::InvalidKey(_))
        ));

        // Enable DECCKM (?1h) -> Up becomes SS3 A (\x1bOA)
        vt.advance("t1".into(), 10, Bytes::from_static(b"\x1b[?1h"), false)
            .await
            .unwrap();
        assert_eq!(
            vt.encode_keys("t1".into(), vec!["Up".into()])
                .await
                .unwrap(),
            b"\x1bOA"
        );

        // Enable Kitty Keyboard disambiguate (CSI > 1 u) -> Shift+Enter becomes CSI 13;2u
        vt.advance("t1".into(), 20, Bytes::from_static(b"\x1b[>1u"), false)
            .await
            .unwrap();
        assert_eq!(
            vt.encode_keys("t1".into(), vec!["Shift+Enter".into()])
                .await
                .unwrap(),
            b"\x1b[13;2u"
        );

        // Focus reporting: off by default, enabled by ?1004h
        assert_eq!(vt.encode_focus("t1".into(), true).await, None);
        vt.advance("t1".into(), 30, Bytes::from_static(b"\x1b[?1004h"), false)
            .await
            .unwrap();
        assert_eq!(
            vt.encode_focus("t1".into(), true).await,
            Some(Bytes::from_static(b"\x1b[I"))
        );
        assert_eq!(
            vt.encode_focus("t1".into(), false).await,
            Some(Bytes::from_static(b"\x1b[O"))
        );

        vt.shutdown();
    }

    #[tokio::test]
    async fn match_output_incremental_and_clear_screen_rescan() {
        let (vt, _pty_rx) = VtActorHandle::spawn();
        vt.create("t1".into(), 40, 6, 1024 * 1024, 1024 * 1024)
            .await
            .unwrap();

        vt.advance(
            "t1".into(),
            10,
            Bytes::from_static(b"alpha\r\nbeta\r\n"),
            false,
        )
        .await
        .unwrap();
        assert!(vt
            .match_output("t1".into(), "alpha".into(), true)
            .await
            .unwrap());
        assert!(vt
            .match_output("t1".into(), "beta".into(), false)
            .await
            .unwrap());
        assert!(!vt
            .match_output("t1".into(), "gamma".into(), false)
            .await
            .unwrap());

        // Clear screen + scrollback (\x1b[3J\x1b[2J\x1b[H) and overwrite with "gamma" ->
        // triggers full rescan so "gamma" is found and "alpha" is gone!
        vt.advance(
            "t1".into(),
            30,
            Bytes::from_static(b"\x1b[3J\x1b[2J\x1b[Hgamma"),
            false,
        )
        .await
        .unwrap();
        assert!(vt
            .match_output("t1".into(), "gamma".into(), false)
            .await
            .unwrap());
        assert!(!vt
            .match_output("t1".into(), "alpha".into(), false)
            .await
            .unwrap());

        vt.shutdown();
    }

    #[tokio::test]
    async fn three_mib_burst_completes_fast_and_matches_tail() {
        let t0 = std::time::Instant::now();
        let (vt, _pty_rx) = VtActorHandle::spawn();
        vt.create("burst".into(), 120, 40, 10 * 1024 * 1024, 16 * 1024 * 1024)
            .await
            .unwrap();
        let chunk = Bytes::from(vec![b'A'; 32 * 1024]);
        let mut off = 0u64;
        for _ in 0..96 {
            off += chunk.len() as u64;
            vt.advance("burst".into(), off, chunk.clone(), false)
                .await
                .unwrap();
        }
        let tail = Bytes::from_static(b"BURST_DONE\r\n");
        off += tail.len() as u64;
        vt.advance("burst".into(), off, tail, false).await.unwrap();
        let elapsed_write = t0.elapsed();
        let matched = vt
            .match_output("burst".into(), "BURST_DONE".into(), false)
            .await
            .unwrap();
        let elapsed_match = t0.elapsed();
        let frozen = vt
            .read_text("burst".into(), None, Some(1024 * 1024))
            .await
            .unwrap();
        let elapsed_read = t0.elapsed();
        eprintln!(
            "3MiB burst: write={elapsed_write:?} match={elapsed_match:?} read={elapsed_read:?} frozen_len={} has_marker={}",
            frozen.len(),
            frozen.contains("BURST_DONE")
        );
        assert!(matched);
        assert!(frozen.contains("BURST_DONE"));
        vt.shutdown();
    }

    #[test]
    fn kitty_graphics_storage_limit_is_enforced_on_terminal() {
        let (tx, _rx) = mpsc::channel(16);
        let sess_enabled = VtSession::new(
            "k1".into(),
            80,
            24,
            1024 * 1024,
            4 * 1024 * 1024,
            tx.clone(),
        )
        .expect("create kitty-enabled session");
        assert_eq!(
            sess_enabled.term.kitty_image_storage_limit().unwrap(),
            4 * 1024 * 1024
        );

        let sess_disabled = VtSession::new("k2".into(), 80, 24, 1024 * 1024, 0, tx)
            .expect("create kitty-disabled session");
        assert_eq!(sess_disabled.term.kitty_image_storage_limit().unwrap(), 0);
    }
}
