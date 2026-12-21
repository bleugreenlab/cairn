pub const STAGING_INFIX: &str = "cairn-install";

pub const REPLACED_INFIX: &str = "cairn-replaced";

pub const STAGING_SWEEP_MINUTES: u64 = 60;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InstallPlatform {
    Posix,
    Windows,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstallStaging {
    path: String,
    replaced_path: String,
    token: String,
}

impl InstallStaging {
    pub fn new(destination: &str, platform: InstallPlatform) -> Self {
        Self::with_token(
            destination,
            platform,
            &uuid::Uuid::new_v4().simple().to_string(),
        )
    }

    pub fn with_token(destination: &str, platform: InstallPlatform, token: &str) -> Self {
        let executable_suffix = match platform {
            InstallPlatform::Posix => "",
            // WHY: Windows runs the staged file for its identity check, and PowerShell cannot
            // reliably invoke a path outside PATHEXT.
            InstallPlatform::Windows => ".exe",
        };
        Self {
            path: format!("{destination}.{STAGING_INFIX}-{token}{executable_suffix}"),
            replaced_path: format!("{destination}.{REPLACED_INFIX}-{token}"),
            token: token.to_string(),
        }
    }

    pub fn path(&self) -> &str {
        &self.path
    }

    pub fn replaced_path(&self) -> &str {
        &self.replaced_path
    }

    pub fn token(&self) -> &str {
        &self.token
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn staging_and_replacement_names_share_the_sweep_infixes() {
        let posix = InstallStaging::with_token("/opt/cairn-exec", InstallPlatform::Posix, "abc");
        assert!(posix.path().contains(STAGING_INFIX));
        assert!(posix.replaced_path().contains(REPLACED_INFIX));

        let windows = InstallStaging::with_token(
            r"C:\Users\dev\cairn-exec.exe",
            InstallPlatform::Windows,
            "abc",
        );
        assert_eq!(
            windows.path(),
            r"C:\Users\dev\cairn-exec.exe.cairn-install-abc.exe"
        );
        assert_eq!(
            windows.replaced_path(),
            r"C:\Users\dev\cairn-exec.exe.cairn-replaced-abc"
        );
    }
}
