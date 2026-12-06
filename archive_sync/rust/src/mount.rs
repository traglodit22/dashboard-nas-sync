use std::fs;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use dashmap::DashMap;

/// Result of checking whether a path sits on a real mounted filesystem under `mount_base`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MountState {
    /// Path is on a different `st_dev` than `mount_base` (or check disabled).
    Mounted,
    /// Path shares `st_dev` with `mount_base`: share is NOT mounted — writing MUST be refused.
    NotMounted,
    /// Mount base does not exist, path is outside base, or `stat` failed.
    /// Legacy invariant: undefined is treated as allowed (e.g. local tests outside `/share`).
    Unknown,
}

impl MountState {
    pub fn is_not_mounted(self) -> bool {
        self == MountState::NotMounted
    }
}

/// Unified mount-check guard replacing 4 separate Bash/Python implementations.
///
/// Compares `st_dev` of `path` (walking up to the nearest existing ancestor if `path`
/// does not exist yet) against `st_dev` of `mount_base` (default `/share`).
#[derive(Debug)]
pub struct MountGuard {
    enabled: bool,
    mount_base: PathBuf,
    ttl: Duration,
    cache: DashMap<PathBuf, (Instant, MountState)>,
}

impl MountGuard {
    pub fn new(enabled: bool, mount_base: PathBuf, ttl: Duration) -> Self {
        Self {
            enabled,
            mount_base,
            ttl,
            cache: DashMap::new(),
        }
    }

    pub fn state(&self, path: &Path) -> MountState {
        if !self.enabled {
            return MountState::Mounted;
        }
        if !self.ttl.is_zero() {
            let now = Instant::now();
            if let Some(entry) = self.cache.get(path) {
                let (ts, state) = *entry.value();
                if now.saturating_duration_since(ts) < self.ttl {
                    return state;
                }
            }
            let state = check_mount_uncached(path, &self.mount_base);
            self.cache.insert(path.to_path_buf(), (now, state));
            state
        } else {
            check_mount_uncached(path, &self.mount_base)
        }
    }

    /// Returns `Err` strictly when `NotMounted`. `Mounted` and `Unknown` pass.
    pub fn require_mounted(&self, path: &Path) -> Result<(), String> {
        match self.state(path) {
            MountState::Mounted | MountState::Unknown => Ok(()),
            MountState::NotMounted => Err(format!(
                "storage not mounted: {} shares st_dev with base {}",
                path.display(),
                self.mount_base.display()
            )),
        }
    }
}

pub fn check_mount_uncached(path: &Path, mount_base: &Path) -> MountState {
    let base_canonical = match fs::canonicalize(mount_base) {
        Ok(p) => p,
        Err(_) => return MountState::Unknown,
    };
    let base_meta = match fs::metadata(&base_canonical) {
        Ok(m) if m.is_dir() => m,
        _ => return MountState::Unknown,
    };

    // Walk up to the nearest existing ancestor so we can check BEFORE mkdir,
    // and canonicalize it so symlinks (e.g. /var -> /private/var) match mount_base.
    let mut probe = path;
    let probe_canonical = loop {
        match fs::canonicalize(probe) {
            Ok(p) => break p,
            Err(_) => match probe.parent() {
                Some(parent) if parent != probe => probe = parent,
                _ => return MountState::Unknown,
            },
        }
    };

    if !probe_canonical.starts_with(&base_canonical) {
        return MountState::Unknown;
    }

    let probe_meta = match fs::metadata(&probe_canonical) {
        Ok(m) => m,
        Err(_) => return MountState::Unknown,
    };

    if probe_meta.dev() == base_meta.dev() {
        MountState::NotMounted
    } else {
        MountState::Mounted
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn same_filesystem_subdir_is_not_mounted() {
        let base = TempDir::new().unwrap();
        let nested_nonexistent = base.path().join("NAS").join("backups").join("dashboard");
        let guard = MountGuard::new(true, base.path().to_path_buf(), Duration::from_secs(5));
        assert_eq!(guard.state(&nested_nonexistent), MountState::NotMounted);
        assert!(guard.require_mounted(&nested_nonexistent).is_err());
    }

    #[test]
    fn disabled_guard_always_allows() {
        let base = TempDir::new().unwrap();
        let nested = base.path().join("NAS");
        let guard = MountGuard::new(false, base.path().to_path_buf(), Duration::from_secs(5));
        assert_eq!(guard.state(&nested), MountState::Mounted);
        assert!(guard.require_mounted(&nested).is_ok());
    }

    #[test]
    fn path_outside_mount_base_is_unknown_and_allowed() {
        let base = TempDir::new().unwrap();
        let other = TempDir::new().unwrap();
        let guard = MountGuard::new(true, base.path().to_path_buf(), Duration::ZERO);
        assert_eq!(guard.state(other.path()), MountState::Unknown);
        assert!(guard.require_mounted(other.path()).is_ok());
    }
}
