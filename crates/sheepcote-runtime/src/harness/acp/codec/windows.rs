//! Keep the launcher suspended until it and all future descendants belong to our Job.
use std::io;
use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
use std::ptr::{null, null_mut};
use tokio::process::{Child, Command};
use windows_sys::Win32::Foundation::{ERROR_NO_MORE_FILES, INVALID_HANDLE_VALUE};
use windows_sys::Win32::System::{
    Diagnostics::ToolHelp::{
        CreateToolhelp32Snapshot, Thread32First, Thread32Next, TH32CS_SNAPTHREAD, THREADENTRY32,
    },
    JobObjects::{
        AssignProcessToJobObject, CreateJobObjectW, JobObjectBasicAccountingInformation,
        JobObjectExtendedLimitInformation, QueryInformationJobObject, SetInformationJobObject,
        TerminateJobObject, JOBOBJECT_BASIC_ACCOUNTING_INFORMATION,
        JOBOBJECT_EXTENDED_LIMIT_INFORMATION, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
    },
    Threading::{
        GetProcessIdOfThread, OpenThread, ResumeThread, CREATE_NO_WINDOW, CREATE_SUSPENDED,
        THREAD_QUERY_LIMITED_INFORMATION, THREAD_SUSPEND_RESUME,
    },
};

pub(super) struct Job(OwnedHandle);

impl Job {
    pub(super) fn spawn(cmd: &mut Command) -> io::Result<(Child, Self)> {
        unsafe {
            let handle = CreateJobObjectW(null(), null());
            if handle.is_null() {
                return Err(io::Error::last_os_error());
            }
            let job = Self(OwnedHandle::from_raw_handle(handle));
            let mut limits: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = std::mem::zeroed();
            limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
            if SetInformationJobObject(
                handle,
                JobObjectExtendedLimitInformation,
                (&raw const limits).cast(),
                size_of_val(&limits) as u32,
            ) == 0
            {
                return Err(io::Error::last_os_error());
            }

            // kill_on_drop also covers failure before assignment, while the child is suspended.
            let child = cmd
                .creation_flags(CREATE_NO_WINDOW | CREATE_SUSPENDED)
                .kill_on_drop(true)
                .spawn()?;
            let process = child
                .raw_handle()
                .ok_or_else(|| io::Error::other("missing ACP process handle"))?;
            if AssignProcessToJobObject(handle, process) == 0 {
                return Err(io::Error::last_os_error());
            }
            let pid = child
                .id()
                .ok_or_else(|| io::Error::other("missing ACP process ID"))?;
            let thread = initial_thread(pid)?;
            match ResumeThread(thread.as_raw_handle()) {
                1 => Ok((child, job)),
                u32::MAX => Err(io::Error::last_os_error()),
                _ => Err(io::Error::other("unexpected ACP thread suspend count")),
            }
        }
    }

    pub(super) fn terminate(&self) {
        unsafe { TerminateJobObject(self.0.as_raw_handle(), 1) };
    }

    pub(super) fn active_processes(&self) -> io::Result<u32> {
        unsafe {
            let mut info: JOBOBJECT_BASIC_ACCOUNTING_INFORMATION = std::mem::zeroed();
            if QueryInformationJobObject(
                self.0.as_raw_handle(),
                JobObjectBasicAccountingInformation,
                (&raw mut info).cast(),
                size_of_val(&info) as u32,
                null_mut(),
            ) == 0
            {
                return Err(io::Error::last_os_error());
            }
            Ok(info.ActiveProcesses)
        }
    }
}

// Tokio does not expose the primary thread. Reject ambiguous snapshots and recheck TID ownership.
fn initial_thread(pid: u32) -> io::Result<OwnedHandle> {
    unsafe {
        let snapshot = CreateToolhelp32Snapshot(TH32CS_SNAPTHREAD, 0);
        if snapshot == INVALID_HANDLE_VALUE {
            return Err(io::Error::last_os_error());
        }
        let snapshot = OwnedHandle::from_raw_handle(snapshot);
        let mut entry: THREADENTRY32 = std::mem::zeroed();
        let size = size_of_val(&entry) as u32;
        let owner_end = std::mem::offset_of!(THREADENTRY32, th32OwnerProcessID) + size_of::<u32>();
        entry.dwSize = size;
        let mut found = None;
        let mut next = Thread32First(snapshot.as_raw_handle(), &mut entry);
        while next != 0 {
            if (entry.dwSize as usize) < owner_end {
                return Err(io::Error::other("truncated thread snapshot"));
            }
            if entry.th32OwnerProcessID == pid {
                if found.is_some() {
                    return Err(io::Error::other("multiple suspended ACP threads"));
                }
                found = Some(entry.th32ThreadID);
            }
            entry.dwSize = size;
            next = Thread32Next(snapshot.as_raw_handle(), &mut entry);
        }
        let err = io::Error::last_os_error();
        if err.raw_os_error() != Some(ERROR_NO_MORE_FILES as i32) {
            return Err(err);
        }
        let tid = found.ok_or_else(|| io::Error::other("missing suspended ACP thread"))?;
        let thread = OpenThread(
            THREAD_SUSPEND_RESUME | THREAD_QUERY_LIMITED_INFORMATION,
            0,
            tid,
        );
        if thread.is_null() {
            return Err(io::Error::last_os_error());
        }
        let thread = OwnedHandle::from_raw_handle(thread);
        if GetProcessIdOfThread(thread.as_raw_handle()) != pid {
            return Err(io::Error::other("ACP thread owner changed"));
        }
        Ok(thread)
    }
}
