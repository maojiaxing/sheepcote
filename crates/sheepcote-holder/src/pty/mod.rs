//! Platform PTY backends and events delivered to the supervisor.

#[cfg(unix)]
pub mod unix;
#[cfg(windows)]
pub mod windows;

#[cfg(unix)]
pub use unix::UnixPtySession as PlatformPtySession;
#[cfg(windows)]
pub use windows::WindowsPtySession as PlatformPtySession;

#[derive(Debug, Clone)]
pub enum PtyEvent {
    OutputAvailable {
        terminal_id: String,
    },
    Exited {
        terminal_id: String,
        exit_code: Option<i32>,
        signal: Option<String>,
    },
}
