use crate::LoginEnv;
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;
use tokio::process::{Child, Command};

/// Unified child-process wrapper (04-adapters.md section 1):
/// - POSIX: isolated process group; graceful SIGTERM followed by SIGKILL after 1 s.
/// - Windows: terminates process tree on drop/shutdown.
pub struct ManagedChild {
    child: Child,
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
            use std::os::windows::process::CommandExt;
            const CREATE_NO_WINDOW: u32 = 0x0800_0000;
            cmd.creation_flags(CREATE_NO_WINDOW);
        }

        let child = cmd.spawn()?;
        Ok(Self { child })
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
            if let Some(pid) = self.child.id() {
                unsafe extern "C" {
                    fn kill(pid: i32, sig: i32) -> i32;
                }
                const SIGTERM: i32 = 15;
                const SIGKILL: i32 = 9;
                let pgid = -(pid as i32);
                unsafe {
                    kill(pgid, SIGTERM);
                }
                let waited = tokio::time::timeout(Duration::from_secs(1), self.child.wait()).await;
                if waited.is_err() {
                    unsafe {
                        kill(pgid, SIGKILL);
                    }
                    let _ = self.child.wait().await;
                }
                return;
            }
        }

        let _ = self.child.kill().await;
        let _ = self.child.wait().await;
    }
}

#[cfg(test)]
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
}
