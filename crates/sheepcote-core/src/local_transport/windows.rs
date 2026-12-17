//! Windows Named Pipe `local_transport` with current-user SID DACL + `reject_remote_clients`.

use super::{session_id_for_state_dir, LocalEndpointKind, LocalPeerCred};
use std::ffi::c_void;
use std::io;
use std::path::Path;
use std::pin::Pin;
use std::ptr;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::windows::named_pipe::{
    ClientOptions, NamedPipeClient, NamedPipeServer, ServerOptions,
};
use tokio::sync::Mutex;
use windows_sys::Win32::Foundation::{CloseHandle, LocalFree, HANDLE, HLOCAL};
use windows_sys::Win32::Security::Authorization::{
    ConvertSidToStringSidW, ConvertStringSecurityDescriptorToSecurityDescriptorW, SDDL_REVISION_1,
};
use windows_sys::Win32::Security::{
    GetTokenInformation, TokenUser, PSECURITY_DESCRIPTOR, SECURITY_ATTRIBUTES, TOKEN_QUERY,
    TOKEN_USER,
};
use windows_sys::Win32::System::Threading::{GetCurrentProcess, OpenProcessToken};

struct CurrentUserSecurityDescriptor {
    raw: PSECURITY_DESCRIPTOR,
}

// SAFETY: The self-relative SECURITY_DESCRIPTOR allocated by Windows is immutable once constructed.
unsafe impl Send for CurrentUserSecurityDescriptor {}
unsafe impl Sync for CurrentUserSecurityDescriptor {}

impl CurrentUserSecurityDescriptor {
    fn create_for_current_user() -> io::Result<Self> {
        let sid_str = current_user_sid_string()?;
        // Protected DACL granting GENERIC_ALL strictly to the current OS user SID.
        let sddl = format!("D:P(A;;GA;;;{sid_str})\0");
        let sddl_wide: Vec<u16> = sddl.encode_utf16().collect();
        let mut sd: PSECURITY_DESCRIPTOR = ptr::null_mut();
        let ok = unsafe {
            ConvertStringSecurityDescriptorToSecurityDescriptorW(
                sddl_wide.as_ptr(),
                SDDL_REVISION_1,
                &mut sd,
                ptr::null_mut(),
            )
        };
        if ok == 0 || sd.is_null() {
            return Err(io::Error::last_os_error());
        }
        Ok(Self { raw: sd })
    }

    fn as_security_attributes(&self) -> SECURITY_ATTRIBUTES {
        SECURITY_ATTRIBUTES {
            nLength: std::mem::size_of::<SECURITY_ATTRIBUTES>() as u32,
            lpSecurityDescriptor: self.raw,
            bInheritHandle: 0,
        }
    }
}

impl Drop for CurrentUserSecurityDescriptor {
    fn drop(&mut self) {
        if !self.raw.is_null() {
            unsafe {
                LocalFree(self.raw as HLOCAL);
            }
        }
    }
}

fn current_user_sid_string() -> io::Result<String> {
    let mut token: HANDLE = ptr::null_mut();
    let ok = unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut token) };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }

    let mut needed: u32 = 0;
    unsafe {
        GetTokenInformation(token, TokenUser, ptr::null_mut(), 0, &mut needed);
    }
    let mut buf = vec![0u8; needed as usize];
    let ok = unsafe {
        GetTokenInformation(
            token,
            TokenUser,
            buf.as_mut_ptr() as *mut c_void,
            needed,
            &mut needed,
        )
    };
    unsafe {
        CloseHandle(token);
    }
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }

    let token_user = unsafe { &*(buf.as_ptr() as *const TOKEN_USER) };
    let mut sid_wide: *mut u16 = ptr::null_mut();
    let ok = unsafe { ConvertSidToStringSidW(token_user.User.Sid, &mut sid_wide) };
    if ok == 0 || sid_wide.is_null() {
        return Err(io::Error::last_os_error());
    }
    let mut len = 0usize;
    unsafe {
        while *sid_wide.add(len) != 0 {
            len += 1;
        }
        let slice = std::slice::from_raw_parts(sid_wide, len);
        let s = String::from_utf16_lossy(slice);
        LocalFree(sid_wide as HLOCAL);
        Ok(s)
    }
}

fn create_pipe_instance(
    pipe_name: &str,
    sd: &CurrentUserSecurityDescriptor,
    first_instance: bool,
) -> io::Result<NamedPipeServer> {
    let mut opts = ServerOptions::new();
    opts.first_pipe_instance(first_instance)
        .reject_remote_clients(true);
    let mut sa = sd.as_security_attributes();
    // SAFETY: `sa` points to a valid SECURITY_DESCRIPTOR for the duration of `create_with_security_attributes_raw`.
    unsafe { opts.create_with_security_attributes_raw(pipe_name, &mut sa as *mut _ as *mut c_void) }
}

/// Windows Named Pipe listener locked to the current OS user SID and rejecting remote SMB clients.
pub struct LocalListener {
    pipe_name: String,
    sd: CurrentUserSecurityDescriptor,
    next_server: Mutex<NamedPipeServer>,
}

impl LocalListener {
    pub fn bind(state_dir: &Path, kind: LocalEndpointKind) -> io::Result<Self> {
        Self::bind_in_dir(state_dir, kind)
    }

    pub fn bind_in_dir(runtime_dir: &Path, kind: LocalEndpointKind) -> io::Result<Self> {
        let session = session_id_for_state_dir(runtime_dir);
        let pipe_name = kind.windows_pipe_name(&session);
        Self::bind_name(pipe_name)
    }

    pub fn bind_name(pipe_name: String) -> io::Result<Self> {
        let sd = CurrentUserSecurityDescriptor::create_for_current_user()?;
        let server = create_pipe_instance(&pipe_name, &sd, true)?;
        Ok(Self {
            pipe_name,
            sd,
            next_server: Mutex::new(server),
        })
    }

    pub fn pipe_name(&self) -> &str {
        &self.pipe_name
    }

    pub async fn accept(&self) -> io::Result<LocalStream> {
        let mut guard = self.next_server.lock().await;
        guard.connect().await?;
        let replacement = create_pipe_instance(&self.pipe_name, &self.sd, false)?;
        let connected = std::mem::replace(&mut *guard, replacement);
        Ok(LocalStream::Server(connected))
    }
}

/// Windows Named Pipe stream (server or client side).
pub enum LocalStream {
    Server(NamedPipeServer),
    Client(NamedPipeClient),
}

impl LocalStream {
    pub async fn connect(state_dir: &Path, kind: LocalEndpointKind) -> io::Result<Self> {
        Self::connect_in_dir(state_dir, kind).await
    }

    pub async fn connect_in_dir(runtime_dir: &Path, kind: LocalEndpointKind) -> io::Result<Self> {
        let session = session_id_for_state_dir(runtime_dir);
        let pipe_name = kind.windows_pipe_name(&session);
        Self::connect_name(&pipe_name).await
    }

    pub fn peer_credentials(&self) -> io::Result<LocalPeerCred> {
        use std::os::windows::io::AsRawHandle;
        use windows_sys::Win32::System::Pipes::GetNamedPipeClientProcessId;
        match self {
            LocalStream::Server(s) => {
                let mut pid: u32 = 0;
                let ok =
                    unsafe { GetNamedPipeClientProcessId(s.as_raw_handle() as HANDLE, &mut pid) };
                if ok == 0 {
                    return Err(io::Error::last_os_error());
                }
                Ok(LocalPeerCred {
                    pid: Some(pid),
                    uid: None,
                })
            }
            LocalStream::Client(_) => Ok(LocalPeerCred::default()),
        }
    }

    pub async fn connect_name(pipe_name: &str) -> io::Result<Self> {
        loop {
            match ClientOptions::new().open(pipe_name) {
                Ok(client) => return Ok(LocalStream::Client(client)),
                Err(e) if e.raw_os_error() == Some(231) => {
                    // ERROR_PIPE_BUSY: wait briefly for server to recreate next instance.
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                }
                Err(e) => return Err(e),
            }
        }
    }
}

impl AsyncRead for LocalStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match &mut *self {
            LocalStream::Server(s) => Pin::new(s).poll_read(cx, buf),
            LocalStream::Client(c) => Pin::new(c).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for LocalStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match &mut *self {
            LocalStream::Server(s) => Pin::new(s).poll_write(cx, buf),
            LocalStream::Client(c) => Pin::new(c).poll_write(cx, buf),
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match &mut *self {
            LocalStream::Server(s) => Pin::new(s).poll_flush(cx),
            LocalStream::Client(c) => Pin::new(c).poll_flush(cx),
        }
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match &mut *self {
            LocalStream::Server(s) => Pin::new(s).poll_shutdown(cx),
            LocalStream::Client(c) => Pin::new(c).poll_shutdown(cx),
        }
    }
}
