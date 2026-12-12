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
//!   run as another user, which the server shares only a group with, and
//!   with no capabilities at all. A job can then read no file the server
//!   alone can (a key file of mode 0400), can't get back to the server's
//!   user, and can't signal or trace the server. Without it, a job runs as
//!   the server's own user, so it can read any file the server can read and
//!   signal the server (README, "Security"); `JOB_USER=server` says so
//!   explicitly.
//!
//! Jobs share one user (the server's, or `JOB_USER`), so a job can reach
//! the scratch dirs of other jobs running at the same time.

use std::ffi::OsStr;
use std::io;
use std::path::Path;

/// `JOB_USER=<uid>:<gid>`: the user and group jobs run as.
///
/// The server needs `CAP_SETUID` and `CAP_SETGID` to start jobs as it and
/// `CAP_KILL` to stop them (to cancel one, time it out, or shut down), must
/// itself be in the group (or hold `CAP_DAC_OVERRIDE`) to read and remove
/// what jobs write, and must own the scratch dir (or hold `CAP_CHOWN`, to
/// take it over). Then:
///
/// - the job holds no capabilities, whatever the server holds (ambient ones
///   included, which `setuid` from a non-root user keeps): between `fork`
///   and `exec`, after the uid and gid are set, every set is cleared (the
///   bounding set where the server may) and `NO_NEW_PRIVS` set, so `exec`
///   can't grant any either (file capabilities, set-user-ID programs). The
///   child checks the sets read zero before it `exec`s, and the server
///   checks the running job again ([`check_job_caps`]);
/// - the scratch dir is the server's and the job group's, mode `2750`
///   (setgid), and every work dir in it `2770`, so the files in them are the
///   group's;
/// - the job's umask is `007`, and what the server creates there gets the
///   same modes exactly (dirs `2770`, files `660`, whatever the server's own
///   umask): what either side writes there, the other can read, and no one
///   else. The server's own umask is left alone;
/// - a job that takes the group's access to its own files away is cleaned
///   up as the job's user ([`remove_as`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct JobUser {
    pub uid: u32,
    pub gid: u32,
}

/// `JOB_USER`: unset, `server` (jobs run as the server's own user, which is
/// also what unset means, but chosen explicitly), or `<uid>:<gid>`. Returns
/// the user, if any, and whether `server` was chosen.
pub fn job_user_setting(raw: Option<&str>) -> Result<(Option<JobUser>, bool), String> {
    match raw.map(str::trim) {
        None => Ok((None, false)),
        Some("server") => Ok((None, true)),
        Some(user) => JobUser::parse(user).map(|u| (Some(u), false)),
    }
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
        if !has(CAP_SETUID) || !has(CAP_SETGID) || !has(CAP_KILL) {
            return Err(format!(
                "JOB_USER is set, but the server lacks CAP_SETUID, CAP_SETGID or CAP_KILL \
                 (effective capabilities {caps:#x}): it needs the first two to start jobs as \
                 {}:{} and CAP_KILL to stop them",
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
    /// standard library drops them when it sets the uid), no capabilities and
    /// umask `007` ([`contain`], run after the uid is set).
    pub fn apply(&self, cmd: &mut tokio::process::Command) {
        cmd.uid(self.uid).gid(self.gid);
        // SAFETY: runs in the child between fork and exec; it makes only
        // async-signal-safe system calls and allocates nothing.
        unsafe { cmd.pre_exec(contain) };
    }
}

/// `capget`/`capset`'s header and data (version 3: two data entries).
#[repr(C)]
struct CapHeader {
    version: u32,
    pid: libc::c_int,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct CapData {
    effective: u32,
    permitted: u32,
    inheritable: u32,
}

const LINUX_CAPABILITY_VERSION_3: u32 = 0x2008_0522;
/// Past the last capability any kernel has; `prctl` says `EINVAL` there.
const CAP_LIMIT: libc::c_ulong = 64;

/// In a job's child, between `fork` and `exec` and after the uid and gid are
/// set: umask `007`; drop every capability (the bounding set as far as the
/// server may, which needs CAP_SETPCAP; then ambient, inheritable, permitted
/// and effective); set `NO_NEW_PRIVS`; and fail the spawn unless all of them
/// read zero. Async-signal-safe: system calls only, no allocation.
fn contain() -> io::Result<()> {
    let fail = || Err(io::Error::last_os_error());
    // SAFETY: plain umask/prctl/syscall calls on this (child) process, with
    // pointers to live, correctly laid out structs.
    unsafe {
        libc::umask(0o007);
        for cap in 0..CAP_LIMIT {
            if libc::prctl(libc::PR_CAPBSET_DROP, cap, 0, 0, 0) != 0
                && io::Error::last_os_error().raw_os_error() == Some(libc::EINVAL)
            {
                break;
            }
        }
        if libc::prctl(
            libc::PR_CAP_AMBIENT,
            libc::PR_CAP_AMBIENT_CLEAR_ALL,
            0,
            0,
            0,
        ) != 0
        {
            return fail();
        }
        let mut header = CapHeader {
            version: LINUX_CAPABILITY_VERSION_3,
            pid: 0,
        };
        let none = [CapData::default(); 2];
        if libc::syscall(libc::SYS_capset, &mut header, none.as_ptr()) != 0 {
            return fail();
        }
        if libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) != 0 {
            return fail();
        }
        // Read it all back: exec only with nothing left.
        let mut now = [CapData::default(); 2];
        if libc::syscall(libc::SYS_capget, &mut header, now.as_mut_ptr()) != 0 {
            return fail();
        }
        let refused = Err(io::Error::from_raw_os_error(libc::EPERM));
        if now
            .iter()
            .any(|d| d.effective != 0 || d.permitted != 0 || d.inheritable != 0)
        {
            return refused;
        }
        for cap in 0..CAP_LIMIT {
            match libc::prctl(libc::PR_CAP_AMBIENT, libc::PR_CAP_AMBIENT_IS_SET, cap, 0, 0) {
                0 => {}
                1 => return refused,
                _ => break,
            }
        }
        if libc::prctl(libc::PR_GET_NO_NEW_PRIVS, 0, 0, 0, 0) != 1 {
            return refused;
        }
    }
    Ok(())
}

/// The capabilities a running job holds (`CapInh`, `CapPrm`, `CapEff` and
/// `CapAmb` of `/proc/<pid>/status`, or-ed), if it is still there to read.
fn job_caps(pid: u32) -> Option<u64> {
    let status = std::fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
    let mut caps = 0;
    for line in status.lines() {
        for set in ["CapInh:", "CapPrm:", "CapEff:", "CapAmb:"] {
            if let Some(hex) = line.strip_prefix(set) {
                caps |= u64::from_str_radix(hex.trim(), 16).ok()?;
            }
        }
    }
    Some(caps)
}

/// After a `JOB_USER` job (or worker) has started: it must hold no
/// capabilities (see [`contain`], which already checked before `exec`).
/// `Err` says the caller must stop it at once.
pub fn check_job_caps(pid: u32) -> Result<(), String> {
    match job_caps(pid) {
        Some(caps) if caps != 0 => Err(format!(
            "refused: the job started with capabilities {caps:#x} (JOB_USER jobs hold none)"
        )),
        _ => Ok(()),
    }
}

/// Send `signal` to the process group `pgid` (a job's, or a worker's). A
/// group that is gone already is no error; anything else is (with
/// `JOB_USER`, signalling another user's process needs CAP_KILL), and the
/// caller must treat the job as still running.
pub fn kill_group(pgid: u32, signal: libc::c_int) -> io::Result<()> {
    let pgid =
        libc::pid_t::try_from(pgid).map_err(|_| io::Error::from(io::ErrorKind::InvalidInput))?;
    // SAFETY: kill has no memory arguments.
    if unsafe { libc::kill(-pgid, signal) } == 0 {
        return Ok(());
    }
    match io::Error::last_os_error() {
        e if e.raw_os_error() == Some(libc::ESRCH) => Ok(()),
        e => Err(e),
    }
}

const CAP_DAC_OVERRIDE: u32 = 1;
const CAP_KILL: u32 = 5;
const CAP_SETGID: u32 = 6;
const CAP_SETUID: u32 = 7;

/// Whether `user` could read a file with this owner, group and mode (it has
/// no supplementary groups). Its owner could, whatever the mode: an owner can
/// change it.
pub fn readable_by(meta: &std::fs::Metadata, user: JobUser) -> bool {
    use std::os::unix::fs::MetadataExt;
    let mode = meta.mode();
    meta.uid() == user.uid || (meta.gid() == user.gid && mode & 0o040 != 0) || mode & 0o004 != 0
}

/// Check that `user` can't read the open file `file` (at `path`): a key only
/// the server may read.
pub fn check_private_file(file: &std::fs::File, _path: &Path, user: JobUser) -> Result<(), String> {
    let meta = file.metadata().map_err(|e| e.to_string())?;
    if readable_by(&meta, user) {
        return Err(format!(
            "JOB_USER {}:{} could read it; make it the server's only (owned by the server's \
             user, mode 0400)",
            user.uid, user.gid
        ));
    }
    Ok(())
}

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
/// and the job group's, setgid, mode 2750 (see [`JobUser`]).
pub fn prepare_scratch(dir: &Path, user: JobUser) -> Result<(), String> {
    use std::os::unix::fs::PermissionsExt;
    // SAFETY: geteuid has no arguments.
    let euid = unsafe { libc::geteuid() };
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
    fn job_user_is_numbers_or_server() {
        assert_eq!(job_user_setting(None), Ok((None, false)));
        assert_eq!(job_user_setting(Some(" server ")), Ok((None, true)));
        assert_eq!(
            job_user_setting(Some("65533:65532")).map(|(u, _)| u),
            Ok(Some(JobUser {
                uid: 65533,
                gid: 65532
            }))
        );
        assert!(job_user_setting(Some("Server")).is_err());
    }

    #[test]
    fn a_file_is_readable_by_its_owner_its_group_or_anyone() {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let dir = crate::testutil::TempDir::new();
        let path = dir.0.join("key");
        std::fs::write(&path, "k").unwrap();
        let meta = |mode: u32| {
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
            std::fs::metadata(&path).unwrap()
        };
        let m = meta(0o400);
        let (me, my_group) = (m.uid(), m.gid());
        let other = JobUser {
            uid: me + 1,
            gid: my_group + 1,
        };
        let in_my_group = JobUser {
            uid: me + 1,
            gid: my_group,
        };
        let owner = JobUser {
            uid: me,
            gid: my_group + 1,
        };
        assert!(!readable_by(&meta(0o400), other));
        assert!(!readable_by(&meta(0o400), in_my_group));
        assert!(readable_by(&meta(0o440), in_my_group));
        assert!(!readable_by(&meta(0o440), other));
        assert!(readable_by(&meta(0o404), other));
        assert!(readable_by(&meta(0o000), owner));
    }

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
