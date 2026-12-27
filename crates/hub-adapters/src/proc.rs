use crate::LoginEnv;
use std::path::Path;
use std::process::Stdio;
#[cfg(unix)]
use std::time::Duration;
use tokio::process::{Child, Command};

#[cfg(windows)]
struct WinJobHandle(windows_sys::Win32::Foundation::HANDLE);

#[cfg(windows)]
unsafe impl Send for WinJobHandle {}
#[cfg(windows)]
unsafe impl Sync for WinJobHandle {}

#[cfg(windows)]
impl WinJobHandle {
    fn create_kill_on_close() -> std::io::Result<Self> {
        use std::mem::{size_of, zeroed};
        use std::ptr::null;
        use windows_sys::Win32::Foundation::CloseHandle;
        use windows_sys::Win32::System::JobObjects::{
            CreateJobObjectW, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
            JOBOBJECT_EXTENDED_LIMIT_INFORMATION, JobObjectExtendedLimitInformation,
            SetInformationJobObject,
        };

        let job = unsafe { CreateJobObjectW(null(), null()) };
        if job.is_null() {
            return Err(std::io::Error::last_os_error());
        }
        let mut info: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = unsafe { zeroed() };
        info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
        let ok = unsafe {
            SetInformationJobObject(
                job,
                JobObjectExtendedLimitInformation,
                (&raw const info).cast(),
                size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
            )
        };
        if ok == 0 {
            let err = std::io::Error::last_os_error();
            unsafe {
                CloseHandle(job);
            }
            return Err(err);
        }
        Ok(Self(job))
    }

    fn assign_process(
        &self,
        handle: windows_sys::Win32::Foundation::HANDLE,
    ) -> std::io::Result<()> {
        use windows_sys::Win32::System::JobObjects::AssignProcessToJobObject;
        let ok = unsafe { AssignProcessToJobObject(self.0, handle) };
        if ok == 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(())
    }

    fn close_now(&mut self) {
        use windows_sys::Win32::Foundation::CloseHandle;
        if !self.0.is_null() {
            unsafe {
                CloseHandle(self.0);
            }
            self.0 = std::ptr::null_mut();
        }
    }
}

#[cfg(windows)]
impl Drop for WinJobHandle {
    fn drop(&mut self) {
        self.close_now();
    }
}

/// Unified child-process wrapper (04-adapters.md section 1):
/// - POSIX: isolated process group; graceful SIGTERM followed by SIGKILL after 1 s; kills group on Drop.
/// - Windows: Job Object with `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE` terminates entire process tree on drop/shutdown.
pub struct ManagedChild {
    child: Child,
    #[cfg(unix)]
    pgid: Option<i32>,
    #[cfg(windows)]
    job: Option<WinJobHandle>,
}

impl ManagedChild {
    pub fn spawn(
        program: &Path,
        args: &[&str],
        cwd: &Path,
        env: &LoginEnv,
    ) -> std::io::Result<Self> {
        let mut cmd = Command::new(program);
        cmd.args(args)
            .current_dir(cwd)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .env_clear();

        for (k, v) in env.iter() {
            cmd.env(k, v);
        }

        #[cfg(unix)]
        {
            unsafe {
                cmd.pre_exec(|| {
                    unsafe extern "C" {
                        fn setpgid(pid: i32, pgid: i32) -> i32;
                    }
                    if setpgid(0, 0) != 0 {
                        return Err(std::io::Error::last_os_error());
                    }
                    Ok(())
                });
            }
        }

        #[cfg(windows)]
        {
            // tokio's Command has creation_flags itself on Windows.
            const CREATE_NO_WINDOW: u32 = 0x0800_0000;
            cmd.creation_flags(CREATE_NO_WINDOW);
        }

        let child = cmd.spawn()?;

        #[cfg(unix)]
        let pgid = child.id().map(|pid| pid as i32);

        #[cfg(windows)]
        let job = {
            let job_res = WinJobHandle::create_kill_on_close();
            if let Ok(job_handle) = job_res {
                if let Some(raw_handle) = child.raw_handle() {
                    let _ = job_handle.assign_process(raw_handle as _);
                }
                Some(job_handle)
            } else {
                None
            }
        };

        Ok(Self {
            child,
            #[cfg(unix)]
            pgid,
            #[cfg(windows)]
            job,
        })
    }

    pub fn child_mut(&mut self) -> &mut Child {
        &mut self.child
    }

    pub fn id(&self) -> Option<u32> {
        self.child.id()
    }

    /// Gracefully stop the process group: SIGTERM on POSIX, wait up to 1 s, then SIGKILL.
    pub async fn terminate(&mut self) {
        #[cfg(unix)]
        {
            if let Some(pid) = self
                .pgid
                .take()
                .or_else(|| self.child.id().map(|p| p as i32))
            {
                unsafe extern "C" {
                    fn kill(pid: i32, sig: i32) -> i32;
                }
                const SIGTERM: i32 = 15;
                const SIGKILL: i32 = 9;
                let neg_pgid = -pid;
                unsafe {
                    kill(neg_pgid, SIGTERM);
                }
                let waited = tokio::time::timeout(Duration::from_secs(1), self.child.wait()).await;
                if waited.is_err() {
                    unsafe {
                        kill(neg_pgid, SIGKILL);
                    }
                    let _ = self.child.wait().await;
                }
                return;
            }
        }

        #[cfg(windows)]
        {
            if let Some(mut job) = self.job.take() {
                job.close_now();
            }
        }

        let _ = self.child.kill().await;
        let _ = self.child.wait().await;
    }
}

impl Drop for ManagedChild {
    fn drop(&mut self) {
        #[cfg(unix)]
        {
            if let Some(pid) = self.pgid.take() {
                unsafe extern "C" {
                    fn kill(pid: i32, sig: i32) -> i32;
                }
                const SIGKILL: i32 = 9;
                unsafe {
                    kill(-pid, SIGKILL);
                }
            }
        }
        #[cfg(windows)]
        {
            if let Some(mut job) = self.job.take() {
                job.close_now();
            }
        }
        let _ = self.child.start_kill();
    }
}

// Every test here is Unix-only.
#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[tokio::test]
    async fn spawns_and_terminates_isolated_process_group() {
        let env = LoginEnv::from_current_process();
        let mut child =
            ManagedChild::spawn(Path::new("/bin/sleep"), &["30"], Path::new("/tmp"), &env).unwrap();
        assert!(child.id().is_some());
        child.terminate().await;
        assert!(child.child_mut().try_wait().unwrap().is_some());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn dropping_managed_child_kills_process_group() {
        unsafe extern "C" {
            fn kill(pid: i32, sig: i32) -> i32;
        }
        let env = LoginEnv::from_current_process();
        let child =
            ManagedChild::spawn(Path::new("/bin/sleep"), &["30"], Path::new("/tmp"), &env).unwrap();
        let pid = child.id().unwrap() as i32;
        drop(child);
        // Wait briefly for kernel to reap SIGKILLed process group
        let mut dead = false;
        for _ in 0..20 {
            tokio::time::sleep(Duration::from_millis(25)).await;
            let rc = unsafe { kill(-pid, 0) };
            if rc != 0 {
                dead = true;
                break;
            }
        }
        assert!(dead, "process group {pid} should be killed on Drop");
    }
}
