//! Keeping the server's secrets out of the job command's reach.
//!
//! The job command is the operator's code, but it processes tenant input,
//! so a crafted input can take it over. What it can then reach:
//!
//! - **The server's environment** (S3 keys, every tenant's API key). Not
//!   inherited: the job's environment is the server's minus its secrets
//!   ([`scrub_env`]). Not readable through `/proc/<server>/environ` or
//!   `/proc/<server>/mem` either: the server makes itself non-dumpable at
//!   startup ([`protect_server`]), which also refuses `ptrace` and core
//!   dumps. `execve` resets the flag, so jobs themselves are unaffected.
//! - **Files the server reads.** The server never follows anything the job
//!   left in its work dir (see `safefs`), so the job can't make the server
//!   read a file for it.
//! - **The server's files and process**, with `JOB_USER` ([`JobUser`]): jobs
//!   run as another user, which the server shares only a group with. A job
//!   can then read no file the server alone can (a key file of mode 0400),
//!   and can't signal or trace the server. Without it, a job runs as the
//!   server's own user, so it can read any file the server can read and
//!   signal the server (README, "Security").
//!
//! Jobs share one user (the server's, or `JOB_USER`), so a job can reach
//! the scratch dirs of other jobs running at the same time.

use std::ffi::OsStr;
use std::io;
use std::path::Path;

/// `JOB_USER=<uid>:<gid>`: the user and group jobs run as.
///
/// The server needs `CAP_SETUID` and `CAP_SETGID` to start jobs as it, must
/// itself be in the group (or hold `CAP_DAC_OVERRIDE`) to read and remove
/// what jobs write, and must own the scratch dir (or hold `CAP_CHOWN`, to
/// take it over). Then:
///
/// - the scratch dir is the server's and the job group's, mode `2750`
///   (setgid), and every work dir in it `2770`, so the files in them are the
///   group's;
/// - the server's umask, which jobs inherit, is `007`: what either side
///   writes there, the other can read, and no one else;
/// - a job that takes the group's access to its own files away is cleaned
///   up as the job's user ([`remove_as`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct JobUser {
    pub uid: u32,
    pub gid: u32,
}

impl JobUser {
    /// `<uid>:<gid>`, both numeric (no user database in the image).
    pub fn parse(raw: &str) -> Result<JobUser, String> {
        let bad = || format!("JOB_USER must be <uid>:<gid> (numbers), got {raw:?}");
        let (uid, gid) = raw.trim().split_once(':').ok_or_else(bad)?;
        let (uid, gid) = (
            uid.trim().parse().map_err(|_| bad())?,
            gid.trim().parse().map_err(|_| bad())?,
        );
        if uid == 0 {
            return Err("JOB_USER must not be root (uid 0)".into());
        }
        Ok(JobUser { uid, gid })
    }

    /// Whether this server can run jobs as this user: see [`JobUser`].
    pub fn check(&self) -> Result<(), String> {
        // SAFETY: getters with no arguments.
        let (euid, egid) = unsafe { (libc::geteuid(), libc::getegid()) };
        if self.uid == euid {
            return Err(format!(
                "JOB_USER {}:{} is the server's own uid: jobs need a user of their own",
                self.uid, self.gid
            ));
        }
        let caps = effective_caps()?;
        let has = |cap: u32| caps & (1 << cap) != 0;
        if !has(CAP_SETUID) || !has(CAP_SETGID) {
            return Err(format!(
                "JOB_USER is set, but the server lacks CAP_SETUID and CAP_SETGID \
                 (effective capabilities {caps:#x}), so it can't start jobs as {}:{}",
                self.uid, self.gid
            ));
        }
        if egid != self.gid && !groups()?.contains(&self.gid) && !has(CAP_DAC_OVERRIDE) {
            return Err(format!(
                "JOB_USER is set, but the server is not in group {}: it must be, to read \
                 and remove what jobs write (run it with that group, or as an extra one)",
                self.gid
            ));
        }
        Ok(())
    }

    /// Run `cmd` as this user and group, with no supplementary groups (the
    /// standard library drops them when it sets the uid).
    pub fn apply(&self, cmd: &mut tokio::process::Command) {
        cmd.uid(self.uid).gid(self.gid);
    }
}

const CAP_DAC_OVERRIDE: u32 = 1;
const CAP_SETGID: u32 = 6;
const CAP_SETUID: u32 = 7;

/// This process's effective capabilities (`CapEff` in `/proc/self/status`).
pub fn effective_caps() -> Result<u64, String> {
    let status = std::fs::read_to_string("/proc/self/status")
        .map_err(|e| format!("reading /proc/self/status: {e}"))?;
    status
        .lines()
        .find_map(|l| l.strip_prefix("CapEff:"))
        .and_then(|hex| u64::from_str_radix(hex.trim(), 16).ok())
        .ok_or_else(|| "no CapEff in /proc/self/status".to_string())
}

/// This process's supplementary groups.
fn groups() -> Result<Vec<u32>, String> {
    // SAFETY: a size query, then a fill of a buffer of that size.
    let n = unsafe { libc::getgroups(0, std::ptr::null_mut()) };
    let mut out = vec![0; usize::try_from(n).map_err(|_| "getgroups failed".to_string())?];
    let n = unsafe { libc::getgroups(n, out.as_mut_ptr()) };
    out.truncate(usize::try_from(n).map_err(|_| "getgroups failed".to_string())?);
    Ok(out)
}

/// Set up the scratch dir for `user`, before it is cleared: the server's
/// and the job group's, setgid, mode 2750, and the server's umask 007 (see
/// [`JobUser`]).
pub fn prepare_scratch(dir: &Path, user: JobUser) -> Result<(), String> {
    use std::os::unix::fs::PermissionsExt;
    // SAFETY: umask can't fail; geteuid has no arguments.
    let euid = unsafe {
        libc::umask(0o007);
        libc::geteuid()
    };
    let shown = dir.display();
    std::fs::create_dir_all(dir).map_err(|e| format!("creating the scratch dir {shown}: {e}"))?;
    std::os::unix::fs::chown(dir, Some(euid), Some(user.gid)).map_err(|e| {
        format!(
            "giving the scratch dir {shown} to the server and JOB_USER's group {}: {e} (the \
             server must own it, or hold CAP_CHOWN)",
            user.gid
        )
    })?;
    std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o2750))
        .map_err(|e| format!("setting the scratch dir {shown} to mode 2750: {e}"))
}

/// Remove what is in the directory `dir` as the job's user, for when the
/// server can't: the job took the group's access to its own files away.
/// The removal runs on a thread of its own, with the job's filesystem uid
/// and gid (`setfsuid` and `setfsgid` are per thread on Linux), so as the
/// owner it can make each directory removable first. `dir` itself (the
/// server's) is left to the caller.
pub fn remove_as(dir: &Path, user: JobUser) -> io::Result<()> {
    let dir = dir.to_path_buf();
    std::thread::spawn(move || {
        // SAFETY: plain credential calls on this thread only, which ends
        // right after; the second call of each reads back the value set.
        unsafe {
            libc::setfsgid(user.gid);
            libc::setfsuid(user.uid);
            if libc::setfsgid(user.gid) as u32 != user.gid
                || libc::setfsuid(user.uid) as u32 != user.uid
            {
                return Err(io::Error::other("could not take the job's user"));
            }
        }
        for entry in std::fs::read_dir(&dir)? {
            let entry = entry?;
            let path = entry.path();
            if entry.file_type()?.is_dir() {
                make_removable(&path, user.uid)?;
                std::fs::remove_dir_all(&path)?;
            } else {
                std::fs::remove_file(&path)?;
            }
        }
        Ok(())
    })
    .join()
    .map_err(|_| io::Error::other("the cleanup thread panicked"))?
}

/// Give the job's user full access to each of its own directories at and
/// below `dir`, so they can be emptied (the server's own directories there
/// are the group's already). Links are never followed, and a chmod as the
/// job's user can only reach the job's own files anyway.
fn make_removable(dir: &Path, uid: u32) -> io::Result<()> {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    if std::fs::symlink_metadata(dir)?.uid() == uid {
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))?;
    }
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            make_removable(&entry.path(), uid)?;
        }
    }
    Ok(())
}

/// Variables a job never sees: jobcell's own settings that hold secrets
/// (`API_KEYS`, and every `S3_*` and `CALLBACK_*` one, so a secret added
/// there later is covered too), and the object store's root credentials
/// (`RUSTFS_*`), in case a deployment passes its whole `.env` to jobcell.
pub fn is_server_secret(name: &OsStr) -> bool {
    let name = name.as_encoded_bytes();
    name == b"API_KEYS"
        || name.starts_with(b"S3_")
        || name.starts_with(b"CALLBACK_")
        || name.starts_with(b"RUSTFS_")
}

/// Remove the server's secrets ([`is_server_secret`]) from what `cmd`
/// inherits.
pub fn scrub_env(cmd: &mut tokio::process::Command) {
    for (name, _) in std::env::vars_os() {
        if is_server_secret(&name) {
            cmd.env_remove(name);
        }
    }
}

/// Make the server non-dumpable: a process of the same user can then no
/// longer read `/proc/<server>/{environ,mem,…}`, `ptrace` it, or get a core
/// dump of it. Process-wide and idempotent.
pub fn protect_server() -> Result<(), String> {
    // SAFETY: a plain prctl call with integer arguments.
    let rc = unsafe { libc::prctl(libc::PR_SET_DUMPABLE, 0, 0, 0, 0) };
    if rc != 0 {
        return Err(format!(
            "prctl(PR_SET_DUMPABLE, 0): {}",
            std::io::Error::last_os_error()
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn job_user_parses_numbers_only() {
        assert_eq!(
            JobUser::parse("65533:65532"),
            Ok(JobUser {
                uid: 65533,
                gid: 65532
            })
        );
        for bad in ["nobody", "65533", "65533:", ":65532", "a:b", "0:0", "-1:5"] {
            assert!(JobUser::parse(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn the_server_s_secrets_are_scrubbed() {
        for name in [
            "API_KEYS",
            "S3_ACCESS_KEY",
            "S3_SECRET_KEY",
            "S3_ENDPOINT",
            "CALLBACK_KEY_FILE",
            "RUSTFS_SECRET_KEY",
        ] {
            assert!(is_server_secret(OsStr::new(name)), "{name}");
        }
        for name in [
            "PATH",
            "HOME",
            "JOB_ID",
            "MODEL_DIR",
            "API_KEYS_X",
            "MY_S3_KEY",
        ] {
            assert!(!is_server_secret(OsStr::new(name)), "{name}");
        }
    }
}
