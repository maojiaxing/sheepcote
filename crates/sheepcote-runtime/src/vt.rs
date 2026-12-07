//! Pure-Rust VT screen state (`alacritty_terminal`), lightweight `OSC 7501` status/turn
//! scanner, full-screen ANSI snapshot serializer (for slow `attach` observers > 4 MiB),
//! and `StreamGap` parser reset (`CAN 0x18`).

use alacritty_terminal::event::{Event, EventListener};
use alacritty_terminal::grid::Dimensions;
use alacritty_terminal::index::{Column, Line};
use alacritty_terminal::term::cell::Flags;
use alacritty_terminal::term::{Config as TermConfig, Term, TermMode};
use alacritty_terminal::vte::ansi::{Color, NamedColor, Processor};
use sheepcote_proto::methods::TerminalStatus;
use std::fmt::Write as _;

#[derive(Clone, Default)]
struct NoopEventListener;

impl EventListener for NoopEventListener {
    fn send_event(&self, _event: Event) {}
}

#[derive(Debug, Clone, Copy)]
struct TermDimensions {
    cols: usize,
    rows: usize,
}

impl Dimensions for TermDimensions {
    fn total_lines(&self) -> usize {
        self.rows
    }

    fn screen_lines(&self) -> usize {
        self.rows
    }

    fn columns(&self) -> usize {
        self.cols
    }
}

/// Incremental state machine scanning raw PTY bytes for `OSC 7501 ; <k=v;...> (BEL | ST)`.
#[derive(Debug, Default)]
struct Osc7501Scanner {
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
    fn feed(&mut self, bytes: &[u8]) -> Vec<TerminalStatus> {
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

    fn reset(&mut self) {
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

/// Pure-Rust VT terminal state wrapping `alacritty_terminal::Term` and `OSC 7501` status tracking.
pub struct VtTerminal {
    term: Term<NoopEventListener>,
    processor: Processor,
    osc_scanner: Osc7501Scanner,
    cols: u16,
    rows: u16,
    status: TerminalStatus,
    turn: u64,
}

impl VtTerminal {
    pub fn new(cols: u16, rows: u16, scrollback_lines: usize) -> Self {
        let c = cols.max(2);
        let r = rows.max(1);
        let cfg = TermConfig {
            scrolling_history: scrollback_lines,
            ..Default::default()
        };
        let dims = TermDimensions {
            cols: c as usize,
            rows: r as usize,
        };
        Self {
            term: Term::new(cfg, &dims, NoopEventListener),
            processor: Processor::new(),
            osc_scanner: Osc7501Scanner::default(),
            cols: c,
            rows: r,
            status: TerminalStatus::Idle,
            turn: 0,
        }
    }

    pub fn size(&self) -> (u16, u16) {
        (self.cols, self.rows)
    }

    pub fn status(&self) -> TerminalStatus {
        self.status
    }

    pub fn turn(&self) -> u64 {
        self.turn
    }

    /// Feeds raw PTY output bytes through both the `OSC 7501` scanner and `alacritty_terminal`.
    /// Returns `Some((new_status, new_turn))` if `OSC 7501` changed status or turn.
    pub fn advance(&mut self, bytes: &[u8]) -> Option<(TerminalStatus, u64)> {
        let mut changed = None;
        for new_status in self.osc_scanner.feed(bytes) {
            if let Some(pair) = self.apply_status(new_status) {
                changed = Some(pair);
            }
        }
        for &b in bytes {
            self.processor.advance(&mut self.term, b);
        }
        changed
    }

    /// Applies an explicit status update (from `OSC 7501` or `terminal.report_status`).
    ///
    /// Rule: whenever status transitions OUT of `Working` into another state, `turn += 1`.
    pub fn apply_status(&mut self, new_status: TerminalStatus) -> Option<(TerminalStatus, u64)> {
        if new_status == self.status {
            return None;
        }
        if self.status == TerminalStatus::Working && new_status != TerminalStatus::Working {
            self.turn = self.turn.saturating_add(1);
        }
        self.status = new_status;
        Some((self.status, self.turn))
    }

    /// Handles a `holder` `StreamGap`: injects `CAN (0x18)` to abort any truncated escape
    /// sequence and resets both the OSC scanner and `vte` parser state.
    pub fn handle_stream_gap(&mut self) {
        self.osc_scanner.reset();
        self.processor.advance(&mut self.term, 0x18);
        self.processor = Processor::new();
    }

    /// Resizes the VT grid.
    pub fn resize(&mut self, cols: u16, rows: u16) {
        let c = cols.max(2);
        let r = rows.max(1);
        self.cols = c;
        self.rows = r;
        self.term.resize(TermDimensions {
            cols: c as usize,
            rows: r as usize,
        });
    }

    /// Extracts rendered screen + scrollback text (optionally truncated to `last_lines`).
    pub fn read_text(&self, last_lines: Option<u32>) -> String {
        let grid = self.term.grid();
        let total = grid.total_lines();
        let screen = grid.screen_lines();
        let history = total.saturating_sub(screen);
        let top_line = -(history as i32);
        let bottom_line = (screen as i32) - 1;

        let mut lines: Vec<String> = Vec::with_capacity(total);
        for l in top_line..=bottom_line {
            let row = &grid[Line(l)];
            let mut s = String::new();
            for col in 0..grid.columns() {
                let cell = &row[Column(col)];
                if !cell.flags.contains(Flags::WIDE_CHAR_SPACER) {
                    s.push(cell.c);
                }
            }
            lines.push(s.trim_end().to_string());
        }

        // Trim trailing empty lines at bottom of screen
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

    /// Serializes the authoritative `alacritty_terminal::Grid` into a full-screen ANSI escape
    /// snapshot (leading `CAN`, alternate-screen mode sync, clear screen, SGR attributes,
    /// and cursor restoration) for resetting slow `terminal.attach` observers (`> 4 MiB` backlog).
    pub fn serialize_ansi_snapshot(&self) -> Vec<u8> {
        let grid = self.term.grid();
        let mode = *self.term.mode();
        let alt_screen = mode.contains(TermMode::ALT_SCREEN);

        let mut out = String::with_capacity((self.cols as usize) * (self.rows as usize) * 2);
        // Leading CAN (0x18) aborts any truncated escape sequence in observer terminal
        out.push('\x18');
        if alt_screen {
            out.push_str("\x1b[?1049h");
        } else {
            out.push_str("\x1b[?1049l");
        }
        // Reset SGR, clear display, home cursor
        out.push_str("\x1b[0m\x1b[2J\x1b[H");

        let rows = grid.screen_lines();
        let cols = grid.columns();

        for r in 0..rows {
            if r > 0 {
                out.push_str("\r\n");
            }
            let row = &grid[Line(r as i32)];
            let mut last_fg = Color::Named(NamedColor::Foreground);
            let mut last_bg = Color::Named(NamedColor::Background);
            let mut last_style = Flags::empty();

            // Find last non-default cell on the row to avoid trailing spaces
            let mut last_non_empty = 0usize;
            for c in 0..cols {
                let cell = &row[Column(c)];
                if cell.c != ' '
                    || cell.bg != Color::Named(NamedColor::Background)
                    || cell.flags.intersects(Flags::INVERSE | Flags::UNDERLINE)
                {
                    last_non_empty = c + 1;
                }
            }

            for c in 0..last_non_empty {
                let cell = &row[Column(c)];
                if cell.flags.contains(Flags::WIDE_CHAR_SPACER) {
                    continue;
                }
                let style = cell.flags
                    & (Flags::BOLD
                        | Flags::DIM
                        | Flags::ITALIC
                        | Flags::UNDERLINE
                        | Flags::INVERSE);
                if cell.fg != last_fg || cell.bg != last_bg || style != last_style {
                    write_sgr(&mut out, cell.fg, cell.bg, style);
                    last_fg = cell.fg;
                    last_bg = cell.bg;
                    last_style = style;
                }
                out.push(cell.c);
            }
            if last_fg != Color::Named(NamedColor::Foreground)
                || last_bg != Color::Named(NamedColor::Background)
                || !last_style.is_empty()
            {
                out.push_str("\x1b[0m");
            }
        }

        // Restore cursor position (1-indexed)
        let cursor = grid.cursor.point;
        let cur_row = (cursor.line.0.max(0) as usize) + 1;
        let cur_col = cursor.column.0 + 1;
        let _ = write!(out, "\x1b[{cur_row};{cur_col}H");

        out.into_bytes()
    }
}

fn write_sgr(out: &mut String, fg: Color, bg: Color, style: Flags) {
    out.push_str("\x1b[0");
    if style.contains(Flags::BOLD) {
        out.push_str(";1");
    }
    if style.contains(Flags::DIM) {
        out.push_str(";2");
    }
    if style.contains(Flags::ITALIC) {
        out.push_str(";3");
    }
    if style.contains(Flags::UNDERLINE) {
        out.push_str(";4");
    }
    if style.contains(Flags::INVERSE) {
        out.push_str(";7");
    }
    write_color_code(out, fg, false);
    write_color_code(out, bg, true);
    out.push('m');
}

fn write_color_code(out: &mut String, color: Color, is_bg: bool) {
    match color {
        Color::Named(named) => {
            if let Some(code) = named_color_sgr(named, is_bg) {
                let _ = write!(out, ";{code}");
            }
        }
        Color::Indexed(idx) => {
            let prefix = if is_bg { 48 } else { 38 };
            let _ = write!(out, ";{prefix};5;{idx}");
        }
        Color::Spec(rgb) => {
            let prefix = if is_bg { 48 } else { 38 };
            let _ = write!(out, ";{prefix};2;{};{};{}", rgb.r, rgb.g, rgb.b);
        }
    }
}

fn named_color_sgr(c: NamedColor, is_bg: bool) -> Option<u8> {
    let base: u8 = match c {
        NamedColor::Black => 30,
        NamedColor::Red => 31,
        NamedColor::Green => 32,
        NamedColor::Yellow => 33,
        NamedColor::Blue => 34,
        NamedColor::Magenta => 35,
        NamedColor::Cyan => 36,
        NamedColor::White => 37,
        NamedColor::BrightBlack => 90,
        NamedColor::BrightRed => 91,
        NamedColor::BrightGreen => 92,
        NamedColor::BrightYellow => 93,
        NamedColor::BrightBlue => 94,
        NamedColor::BrightMagenta => 95,
        NamedColor::BrightCyan => 96,
        NamedColor::BrightWhite => 97,
        _ => return None,
    };
    Some(if is_bg { base + 10 } else { base })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn osc_7501_transitions_increment_turn_and_ansi_snapshot_renders() {
        let mut vt = VtTerminal::new(80, 24, 500);
        assert_eq!(vt.status(), TerminalStatus::Idle);
        assert_eq!(vt.turn(), 0);

        // Working does not increment turn
        assert_eq!(
            vt.advance(b"\x1b]7501;status=working\x07hello \x1b[31mred\x1b[0m\r\n"),
            Some((TerminalStatus::Working, 0))
        );
        // Leaving working -> done increments turn to 1 (ST terminator)
        assert_eq!(
            vt.advance(b"\x1b]7501;status=done\x1b\\"),
            Some((TerminalStatus::Done, 1))
        );
        // Side-channel report_status blocked
        assert_eq!(
            vt.apply_status(TerminalStatus::Blocked),
            Some((TerminalStatus::Blocked, 1))
        );

        let text = vt.read_text(None);
        assert!(text.contains("hello red"), "got: {text:?}");

        let snap = vt.serialize_ansi_snapshot();
        assert_eq!(snap[0], 0x18); // leading CAN
        let snap_str = String::from_utf8_lossy(&snap);
        assert!(snap_str.contains("\x1b[2J\x1b[H"));
        assert!(snap_str.contains("hello "));
        assert!(snap_str.contains("red"));

        // StreamGap resets parser cleanly
        vt.advance(b"\x1b]7501;truncated");
        vt.handle_stream_gap();
        vt.advance(b"after-gap");
        assert!(vt.read_text(None).contains("after-gap"));

        // `state=` alias compatibility alongside `status=`
        assert_eq!(
            vt.advance(b"\x1b]7501;state=working\x1b\\"),
            Some((TerminalStatus::Working, 1))
        );
        assert_eq!(
            vt.advance(b"\x1b]7501;state=idle\x07"),
            Some((TerminalStatus::Idle, 2))
        );
    }
}
