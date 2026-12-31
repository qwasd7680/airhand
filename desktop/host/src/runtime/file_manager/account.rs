//! Bind a file session to the account that was signed in at confirmation.
//! In particular, the SYSTEM agent never opens a path under its own token.
use std::path::PathBuf;

use airhand_proto::files::FileError;
use anyhow::Result;

#[cfg(windows)]
use super::super::user_process;

pub(super) struct Account {
    #[cfg(windows)]
    token: Option<user_process::Owned>,
    pub(super) home: PathBuf,
}

impl Account {
    #[cfg(target_os = "macos")]
    pub(super) fn current() -> Result<Self> {
        crate::local::check_desktop_user()?;
        let home = dirs::home_dir().ok_or_else(|| anyhow::anyhow!("no home directory"))?;
        anyhow::ensure!(
            home.is_absolute() && home.parent().is_some(),
            "invalid home"
        );
        Ok(Self { home })
    }

    #[cfg(windows)]
    pub(super) fn current() -> Result<Self> {
        use std::ffi::OsString;
        use std::os::windows::ffi::OsStringExt;
        use windows::Win32::Foundation::HANDLE;
        use windows::Win32::Security::{
            GetTokenInformation, TOKEN_ELEVATION, TOKEN_QUERY, TokenElevation,
        };
        use windows::Win32::System::Threading::{GetCurrentProcess, OpenProcessToken};
        use windows::Win32::UI::Shell::GetUserProfileDirectoryW;
        use windows::core::PWSTR;

        let service = crate::winsvc::is_agent();
        let token = if service {
            // Bound to the agent's session. No user or no token means denial.
            user_process::user_token()?
        } else {
            crate::local::check_desktop_user()?;
            let mut handle = HANDLE::default();
            unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut handle)? };
            user_process::Owned(handle)
        };
        let mut elevation = TOKEN_ELEVATION::default();
        let mut len = 0;
        unsafe {
            GetTokenInformation(
                token.0,
                TokenElevation,
                Some((&raw mut elevation).cast()),
                size_of_val(&elevation) as u32,
                &mut len,
            )?;
        }
        anyhow::ensure!(elevation.TokenIsElevated == 0, "elevated file access");
        let mut profile = vec![0u16; 32768];
        let mut len = profile.len() as u32;
        unsafe {
            GetUserProfileDirectoryW(token.0, Some(PWSTR(profile.as_mut_ptr())), &mut len)?;
        }
        let home = PathBuf::from(OsString::from_wide(
            profile.split(|&c| c == 0).next().unwrap(),
        ));
        anyhow::ensure!(
            home.is_absolute() && home.parent().is_some(),
            "invalid home"
        );
        Ok(Self {
            token: service.then_some(token),
            home,
        })
    }

    /// Only synchronous code is allowed inside this scope. The manager owns
    /// one dedicated worker, while each lazy Provider callback on a blocking
    /// pool thread establishes its own matching impersonation scope.
    pub(super) fn run<T>(&self, f: impl FnOnce() -> Result<T, FileError>) -> Result<T, FileError> {
        #[cfg(windows)]
        if let Some(token) = &self.token {
            use windows::Win32::Security::{ImpersonateLoggedOnUser, RevertToSelf};
            struct Revert;
            impl Drop for Revert {
                fn drop(&mut self) {
                    // Never return a thread with an unexpected token to the pool.
                    if unsafe { RevertToSelf() }.is_err() {
                        std::process::abort();
                    }
                }
            }
            unsafe { ImpersonateLoggedOnUser(token.0) }.map_err(|_| FileError::Denied)?;
            let _scope = Revert;
            return f();
        }
        f()
    }

    #[cfg(test)]
    pub(super) fn testing(home: PathBuf) -> Self {
        Self {
            #[cfg(windows)]
            token: None,
            home,
        }
    }
}
