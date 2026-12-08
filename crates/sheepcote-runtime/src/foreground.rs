//! Live foreground process inspection (`pid`, `name`, `argv`, `cwd`) for managed PTY terminals.
//!
//! Polled periodically by `TerminalService` so `herdr-app` and other clients can track live
//! working directory (`cd`) and foreground command transitions across both local and remote Workers.

use sheepcote_proto::methods::TerminalForeground;

/// Inspects live OS process metadata (`name`, `argv`, `cwd`) for `pid`.
///
/// Returns `None` if the process has exited, is inaccessible, or OS inspection is unsupported.
#[cfg(target_os = "linux")]
pub fn inspect_foreground(pid: u32) -> Option<TerminalForeground> {
    if pid == 0 {
        return None;
    }
    let name = std::fs::read_to_string(format!("/proc/{pid}/comm"))
        .ok()?
        .trim_end_matches(['\r', '\n'])
        .to_string();
    let cmdline = std::fs::read(format!("/proc/{pid}/cmdline")).ok()?;
    let argv: Vec<String> = cmdline
        .split(|&b| b == 0)
        .filter(|part| !part.is_empty())
        .map(|part| String::from_utf8_lossy(part).into_owned())
        .collect();
    let cwd = std::fs::read_link(format!("/proc/{pid}/cwd"))
        .ok()?
        .to_string_lossy()
        .into_owned();
    Some(TerminalForeground {
        pid,
        name,
        argv,
        cwd,
    })
}

/// Inspects live OS process metadata (`name`, `argv`, `cwd`) for `pid` on macOS.
#[cfg(target_os = "macos")]
pub fn inspect_foreground(pid: u32) -> Option<TerminalForeground> {
    if pid == 0 {
        return None;
    }
    let pid_i32 = i32::try_from(pid).ok()?;
    let mut name_buf = [0u8; 256];
    let n = unsafe {
        nix::libc::proc_name(pid_i32, name_buf.as_mut_ptr().cast(), name_buf.len() as u32)
    };
    let name = if n > 0 {
        String::from_utf8_lossy(&name_buf[..n as usize]).into_owned()
    } else {
        String::new()
    };

    let mut vnode: nix::libc::proc_vnodepathinfo = unsafe { std::mem::zeroed() };
    let vnode_size = std::mem::size_of::<nix::libc::proc_vnodepathinfo>() as nix::libc::c_int;
    let got = unsafe {
        nix::libc::proc_pidinfo(
            pid_i32,
            nix::libc::PROC_PIDVNODEPATHINFO,
            0,
            (&raw mut vnode).cast(),
            vnode_size,
        )
    };
    if got != vnode_size {
        return None;
    }
    let cwd = unsafe { std::ffi::CStr::from_ptr(vnode.pvi_cdir.vip_path.as_ptr().cast()) }
        .to_string_lossy()
        .into_owned();
    if cwd.is_empty() {
        return None;
    }
    let argv = macos_procargs(pid_i32).unwrap_or_default();
    Some(TerminalForeground {
        pid,
        name,
        argv,
        cwd,
    })
}

#[cfg(target_os = "macos")]
fn macos_procargs(pid: i32) -> Option<Vec<String>> {
    let mut mib = [nix::libc::CTL_KERN, nix::libc::KERN_PROCARGS2, pid];
    let mut size: nix::libc::size_t = 0;
    let ret = unsafe {
        nix::libc::sysctl(
            mib.as_mut_ptr(),
            3,
            std::ptr::null_mut(),
            &mut size,
            std::ptr::null_mut(),
            0,
        )
    };
    if ret != 0 || size < 4 {
        return None;
    }
    let mut buf = vec![0u8; size];
    let ret = unsafe {
        nix::libc::sysctl(
            mib.as_mut_ptr(),
            3,
            buf.as_mut_ptr().cast(),
            &mut size,
            std::ptr::null_mut(),
            0,
        )
    };
    if ret != 0 {
        return None;
    }
    buf.truncate(size);
    let argc = i32::from_ne_bytes(buf.get(..4)?.try_into().ok()?) as usize;
    let mut rest = &buf[4..];
    let nul = |slice: &[u8]| slice.iter().position(|&b| b == 0);
    rest = &rest[nul(rest)? + 1..]; // skip executable path
    while rest.first() == Some(&0) {
        rest = &rest[1..];
    }
    let mut argv = Vec::with_capacity(argc.min(128));
    for _ in 0..argc {
        let end = nul(rest)?;
        argv.push(String::from_utf8_lossy(&rest[..end]).into_owned());
        rest = &rest[end + 1..];
    }
    Some(argv)
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub fn inspect_foreground(_pid: u32) -> Option<TerminalForeground> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn inspect_foreground_reads_current_process_cwd_and_name() {
        let pid = std::process::id();
        let fg = inspect_foreground(pid).expect("current process foreground");
        assert_eq!(fg.pid, pid);
        assert!(!fg.name.is_empty());
        let expected_cwd = dunce::canonicalize(std::env::current_dir().unwrap()).unwrap();
        let actual_cwd = dunce::canonicalize(&fg.cwd).unwrap();
        assert_eq!(actual_cwd, expected_cwd);
    }
}
