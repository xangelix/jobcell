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
/// itself be in the group (its own or a supplementary one; `CAP_DAC_OVERRIDE`
/// is no substitute: Linux clears a setgid bit set by a non-member, and the
/// files the server makes for the job then aren't the job's group's), and
/// must own the scratch dir (or hold `CAP_CHOWN`, to take it over). Then:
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
        if egid != self.gid && !groups()?.contains(&self.gid) {
            return Err(format!(
                "JOB_USER is set, but the server is not in group {}: it must be (its own group or \
                 a supplementary one, even with CAP_DAC_OVERRIDE), so the work dirs it makes for \
                 jobs keep their setgid bit and what either side writes there is the group's",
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

const CAP_KILL: u32 = 5;
const CAP_SETGID: u32 = 6;
const CAP_SETUID: u32 = 7;

/// Check that `user` can't get at the open file `file` (at `path`), a key
/// only the server may read: neither read it (its owner, group or mode bits,
/// or a POSIX ACL) nor swap it before the next start (write in any directory
/// the path is looked up in, the way the kernel resolves it: see
/// [`lookups`]). The ACLs are read from the file and the directories
/// themselves, and anything that can't be read is refused.
pub fn check_private_file(file: &std::fs::File, path: &Path, user: JobUser) -> Result<(), String> {
    use std::os::fd::AsRawFd;
    use std::os::unix::fs::MetadataExt;
    let JobUser { uid, gid } = user;
    let meta = file.metadata().map_err(|e| e.to_string())?;
    let acl = access_acl(|name, buf, len| {
        // SAFETY: an open descriptor, a valid C string, and a buffer of `len` bytes.
        unsafe { libc::fgetxattr(file.as_raw_fd(), name, buf, len) }
    })?;
    if grants(&meta, acl.as_deref(), user, ACL_READ)? {
        return Err(format!(
            "JOB_USER {uid}:{gid} could read it (its owner, group or mode bits, or a POSIX ACL); \
             make it the server's only: owned by the server's user, mode 0400, no ACL"
        ));
    }
    let (resolved, lookups) = lookups(path)?;
    // The walk must end at the file that was opened (it could only differ
    // after a swap while the server starts).
    let at_end = std::fs::metadata(&resolved).map_err(|e| e.to_string())?;
    if (at_end.dev(), at_end.ino()) != (meta.dev(), meta.ino()) {
        return Err("the path no longer leads to the file opened; try again".into());
    }
    for (dir, entry) in lookups {
        let shown = dir.display();
        let dir_meta = std::fs::metadata(&dir).map_err(|e| format!("{shown}: {e}"))?;
        let c = std::ffi::CString::new(dir.as_os_str().as_encoded_bytes())
            .map_err(|_| format!("{shown}: a NUL in the path"))?;
        let dir_acl = access_acl(|name, buf, len| {
            // SAFETY: a valid C string, and a buffer of `len` bytes.
            unsafe { libc::getxattr(c.as_ptr(), name, buf, len) }
        })
        .map_err(|e| format!("{shown}: {e}"))?;
        if !grants(&dir_meta, dir_acl.as_deref(), user, ACL_WRITE)? {
            continue;
        }
        // In a sticky directory (like /tmp) only an entry's owner (or the
        // directory's) can rename or remove it.
        let sticky = dir_meta.mode() & 0o1000 != 0;
        let entry_owner = std::fs::symlink_metadata(dir.join(&entry))
            .map_err(|e| format!("{shown}: {e}"))?
            .uid();
        if sticky && dir_meta.uid() != uid && entry_owner != uid {
            continue;
        }
        return Err(format!(
            "JOB_USER {uid}:{gid} can write in the directory {shown}, so a job could swap the key \
             before the next start; keep it where only the server (or root) can write"
        ));
    }
    Ok(())
}

/// The most links followed resolving a path, as the kernel's limit.
const MAX_LINKS: usize = 40;
/// The most components looked up resolving a path (links splice theirs in).
const MAX_LOOKUPS: usize = 4096;

/// Resolve `path` the way the kernel does, one component at a time from `/`
/// (a relative path after the current directory's components): `.` is skipped, `..` goes to the parent of
/// the directory reached so far (which has no links left in it, so that is
/// the physical parent), and a link splices its target in front of what is
/// left (from `/` if absolute, else from the link's own directory). Returns
/// where the path ends, and every lookup on the way as (directory, entry):
/// the directories holding the links met included, as a job that can write
/// in one could repoint its link. Too many links (a loop) or lookups, and
/// any entry that can't be read, are errors.
fn lookups(
    path: &Path,
) -> Result<
    (
        std::path::PathBuf,
        Vec<(std::path::PathBuf, std::ffi::OsString)>,
    ),
    String,
> {
    use std::collections::VecDeque;
    use std::path::{Component, PathBuf};
    fn parts(p: &Path) -> VecDeque<Component<'_>> {
        p.components().collect()
    }
    // A relative path is resolved from `/` too, with the current
    // directory's components first, so the directories above the current
    // one are looked up (and checked) as well.
    let path = if path.is_absolute() {
        path.to_path_buf()
    } else {
        let cwd = std::env::current_dir()
            .map_err(|e| format!("the current directory, to resolve a relative path: {e}"))?;
        if !cwd.is_absolute() {
            return Err("the current directory is not reachable from /".into());
        }
        cwd.join(path)
    };
    let mut dir = PathBuf::from("/");
    // Owned, so link targets can be spliced in.
    let mut left: VecDeque<std::ffi::OsString> = parts(&path)
        .into_iter()
        .filter(|c| !matches!(c, Component::RootDir | Component::Prefix(_)))
        .map(|c| c.as_os_str().to_os_string())
        .collect();
    let (mut links, mut looked_up) = (0, Vec::new());
    while let Some(name) = left.pop_front() {
        if name == "." {
            continue;
        }
        if name == ".." {
            dir = dir
                .parent()
                .map_or_else(|| PathBuf::from("/"), Path::to_path_buf);
            continue;
        }
        if looked_up.len() >= MAX_LOOKUPS {
            return Err("its path takes too many lookups to resolve".into());
        }
        looked_up.push((dir.clone(), name.clone()));
        let next = dir.join(&name);
        let meta =
            std::fs::symlink_metadata(&next).map_err(|e| format!("{}: {e}", next.display()))?;
        if !meta.file_type().is_symlink() {
            dir = next;
            continue;
        }
        links += 1;
        if links > MAX_LINKS {
            return Err(format!(
                "its path follows more than {MAX_LINKS} links (a loop?)"
            ));
        }
        let target = std::fs::read_link(&next).map_err(|e| format!("{}: {e}", next.display()))?;
        if target.is_absolute() {
            dir = PathBuf::from("/");
        }
        let mut spliced: VecDeque<std::ffi::OsString> = parts(&target)
            .into_iter()
            .filter(|c| !matches!(c, Component::RootDir | Component::Prefix(_)))
            .map(|c| c.as_os_str().to_os_string())
            .collect();
        spliced.extend(left);
        left = spliced;
    }
    Ok((dir, looked_up))
}

/// POSIX ACL entry tags and permission bits (`linux/posix_acl_xattr.h`).
const ACL_USER: u16 = 0x02;
const ACL_GROUP_OBJ: u16 = 0x04;
const ACL_GROUP: u16 = 0x08;
const ACL_MASK: u16 = 0x10;
const ACL_OTHER: u16 = 0x20;
const ACL_READ: u16 = 4;
const ACL_WRITE: u16 = 2;

/// The `system.posix_acl_access` xattr, through `get(name, buf, len)` (an
/// `fgetxattr` or `getxattr`): `None` if there is none (or the file system
/// has no ACLs, so none can grant anything); any other failure is an error.
fn access_acl(
    get: impl Fn(*const libc::c_char, *mut libc::c_void, usize) -> libc::ssize_t,
) -> Result<Option<Vec<u8>>, String> {
    let name = c"system.posix_acl_access".as_ptr();
    let size = get(name, std::ptr::null_mut(), 0);
    if size < 0 {
        let e = io::Error::last_os_error();
        return match e.raw_os_error() {
            Some(libc::ENODATA) | Some(libc::EOPNOTSUPP) => Ok(None),
            _ => Err(format!("reading its POSIX ACL: {e}")),
        };
    }
    let mut buf = vec![0u8; size as usize];
    let got = get(name, buf.as_mut_ptr().cast(), buf.len());
    if got < 0 {
        return Err(format!(
            "reading its POSIX ACL: {}",
            io::Error::last_os_error()
        ));
    }
    buf.truncate(got as usize);
    Ok(Some(buf))
}

/// Whether `user` (whose only group is its gid) gets `want` on a file with
/// this owner, group and mode, and this access ACL, if any. Leans to yes: the
/// owner always does (it can change the mode or the ACL), and a group class
/// that matches either way counts. An ACL that doesn't parse is an error.
fn grants(
    meta: &std::fs::Metadata,
    acl: Option<&[u8]>,
    user: JobUser,
    want: u16,
) -> Result<bool, String> {
    use std::os::unix::fs::MetadataExt;
    if meta.uid() == user.uid {
        return Ok(true);
    }
    let mode = meta.mode() as u16;
    let Some(raw) = acl else {
        let group = meta.gid() == user.gid && (mode >> 3) & want != 0;
        return Ok(group || mode & want != 0);
    };
    let bad = || "a POSIX ACL it can't parse".to_string();
    let body = raw.strip_prefix(&2u32.to_le_bytes()[..]).ok_or_else(bad)?;
    let (chunks, rest) = body.as_chunks::<8>();
    if !rest.is_empty() {
        return Err(bad());
    }
    let entries: Vec<(u16, u16, u32)> = chunks
        .iter()
        .map(|e| {
            (
                u16::from_le_bytes([e[0], e[1]]),
                u16::from_le_bytes([e[2], e[3]]),
                u32::from_le_bytes([e[4], e[5], e[6], e[7]]),
            )
        })
        .collect();
    let mask = entries.iter().find(|e| e.0 == ACL_MASK).map(|e| e.1);
    Ok(entries.iter().any(|&(tag, perm, id)| {
        let masked = mask.map_or(perm, |m| perm & m);
        match tag {
            ACL_USER => id == user.uid && masked & want != 0,
            ACL_GROUP_OBJ => meta.gid() == user.gid && masked & want != 0,
            ACL_GROUP => id == user.gid && masked & want != 0,
            ACL_OTHER => perm & want != 0,
            _ => false,
        }
    }))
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

    /// A POSIX access ACL, as the `system.posix_acl_access` xattr holds it:
    /// (tag, perms, id) entries in the kernel's order.
    fn set_acl(path: &Path, entries: &[(u16, u16, u32)]) -> bool {
        let mut raw = 2u32.to_le_bytes().to_vec();
        for &(tag, perm, id) in entries {
            raw.extend(tag.to_le_bytes());
            raw.extend(perm.to_le_bytes());
            raw.extend(id.to_le_bytes());
        }
        let p = std::ffi::CString::new(path.as_os_str().as_encoded_bytes()).unwrap();
        // SAFETY: valid C strings and a live buffer of the given length.
        let rc = unsafe {
            libc::setxattr(
                p.as_ptr(),
                c"system.posix_acl_access".as_ptr(),
                raw.as_ptr().cast(),
                raw.len(),
                0,
            )
        };
        rc == 0
    }

    /// V2-1: a key file is refused when a POSIX ACL lets the job user (or its
    /// group) read it, which its mode bits don't show, and when a directory on
    /// its path lets the job user or group write (it could swap the key before
    /// a restart). A sticky directory, like /tmp, is safe for entries the job
    /// user doesn't own.
    /// V3-1 (the review's R14 and R15): the key's path is walked the way the
    /// kernel resolves it, so a directory that holds a symlink met on the way
    /// counts too: the job user could repoint the link, and the key with it,
    /// before the next start. A middle link of a chain, a link followed by
    /// `..`, and a relative link are each refused when their directory is the
    /// job's to write; a chain of links in directories it can't write is
    /// fine; a loop is refused.
    #[test]
    fn a_symlink_the_key_path_goes_through_is_judged_by_its_directory() {
        use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};
        let chmod = |p: &Path, mode: u32| {
            std::fs::set_permissions(p, std::fs::Permissions::from_mode(mode)).unwrap()
        };
        let t = crate::testutil::TempDir::new();
        chmod(&t.0, 0o755);
        let (real, sub, mid, top) = (
            t.0.join("real"),
            t.0.join("real/sub"),
            t.0.join("mid"),
            t.0.join("top"),
        );
        for d in [&real, &sub, &mid, &top] {
            std::fs::create_dir(d).unwrap();
            chmod(d, 0o755);
        }
        std::fs::write(real.join("key"), "k").unwrap();
        chmod(&real.join("key"), 0o400);
        let m = std::fs::metadata(real.join("key")).unwrap();
        let job = JobUser {
            uid: m.uid() + 1,
            gid: m.gid() + 1,
        };
        let check = |path: &Path| {
            let file = std::fs::File::open(path).unwrap();
            check_private_file(&file, path, job)
        };
        symlink(&real, mid.join("s")).unwrap();
        symlink(mid.join("s"), top.join("secrets")).unwrap();
        symlink(&sub, top.join("link")).unwrap();
        symlink("../real", top.join("rel")).unwrap();
        let chain = top.join("secrets/key");
        let dotdot = top.join("link/../key");
        let relative = top.join("rel/key");
        // Every link in a directory only the server can write: fine.
        for path in [&chain, &dotdot, &relative] {
            assert!(check(path).is_ok(), "{}: {:?}", path.display(), check(path));
        }
        // R14: the chain's middle link sits in a directory the job can write.
        chmod(&mid, 0o777);
        assert!(check(&chain).is_err(), "R14: {:?}", check(&chain));
        chmod(&mid, 0o755);
        // R15, and a relative link: the link's own directory is the job's.
        chmod(&top, 0o777);
        assert!(check(&dotdot).is_err(), "R15: {:?}", check(&dotdot));
        assert!(
            check(&relative).is_err(),
            "relative: {:?}",
            check(&relative)
        );
        chmod(&top, 0o755);
        // A loop: refused, not followed forever.
        symlink(t.0.join("loop-b"), t.0.join("loop-a")).unwrap();
        symlink(t.0.join("loop-a"), t.0.join("loop-b")).unwrap();
        let file = std::fs::File::open(real.join("key")).unwrap();
        let looped = check_private_file(&file, &t.0.join("loop-a/key"), job);
        assert!(looped.is_err(), "a loop: {looped:?}");
    }

    /// V4-1 (the review's R18): a relative key path is resolved from `/`, the
    /// current directory's components first, so the directories above the
    /// current one are checked too: a job that can write in one could move
    /// the whole tree aside and plant its own key. The cwd is the whole
    /// process's, so the check runs in a child test process started there.
    #[test]
    fn a_relative_key_path_has_the_current_directory_s_ancestors_checked() {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        const INNER: &str = "JOBCELL_TEST_RELATIVE_KEY_AS";
        if let Ok(ids) = std::env::var(INNER) {
            // In the child, whose cwd is `open/app`.
            let (uid, gid) = ids.split_once(':').unwrap();
            let job = JobUser {
                uid: uid.parse().unwrap(),
                gid: gid.parse().unwrap(),
            };
            let key = Path::new("keys/key");
            let got = check_private_file(&std::fs::File::open(key).unwrap(), key, job);
            eprintln!("V4-1: relative keys/key: {got:?}");
            assert!(
                got.is_err(),
                "the relative path skipped the cwd's ancestors"
            );
            return;
        }
        let chmod = |p: &Path, mode: u32| {
            std::fs::set_permissions(p, std::fs::Permissions::from_mode(mode)).unwrap()
        };
        let t = crate::testutil::TempDir::new();
        chmod(&t.0, 0o755);
        let open = t.0.join("open");
        let app = open.join("app");
        std::fs::create_dir_all(app.join("keys")).unwrap();
        for (d, mode) in [(&open, 0o777), (&app, 0o755), (&app.join("keys"), 0o755)] {
            chmod(d, mode);
        }
        let key = app.join("keys/key");
        std::fs::write(&key, "k").unwrap();
        chmod(&key, 0o400);
        let m = std::fs::metadata(&key).unwrap();
        let job = JobUser {
            uid: m.uid() + 1,
            gid: m.gid() + 1,
        };
        let absolute = check_private_file(&std::fs::File::open(&key).unwrap(), &key, job);
        assert!(absolute.is_err(), "the absolute path: {absolute:?}");
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "isolation::tests::a_relative_key_path_has_the_current_directory_s_ancestors_checked",
                "--nocapture",
                "--test-threads=1",
            ])
            .env(INNER, format!("{}:{}", job.uid, job.gid))
            .current_dir(&app)
            .output()
            .unwrap();
        let err = String::from_utf8_lossy(&child.stderr);
        eprintln!(
            "{}",
            err.lines()
                .filter(|l| l.starts_with("V4-1"))
                .collect::<Vec<_>>()
                .join("\n")
        );
        assert!(child.status.success(), "the child check failed:\n{err}");
    }

    #[test]
    fn a_key_file_is_refused_if_an_acl_or_a_directory_lets_the_job_user_in() {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        const USER_OBJ: u16 = 0x01;
        const USER: u16 = 0x02;
        const GROUP_OBJ: u16 = 0x04;
        const GROUP: u16 = 0x08;
        const MASK: u16 = 0x10;
        const OTHER: u16 = 0x20;
        let chmod = |p: &Path, mode: u32| {
            std::fs::set_permissions(p, std::fs::Permissions::from_mode(mode)).unwrap()
        };
        let dir = crate::testutil::TempDir::new();
        chmod(&dir.0, 0o755);
        let key = dir.0.join("callback.key");
        std::fs::write(&key, "k").unwrap();
        chmod(&key, 0o400);
        let m = std::fs::metadata(&key).unwrap();
        let (me, my_group) = (m.uid(), m.gid());
        let job = JobUser {
            uid: me + 1,
            gid: my_group + 1,
        };
        let check = |user: JobUser| {
            let file = std::fs::File::open(&key).unwrap();
            check_private_file(&file, &key, user)
        };
        assert!(check(job).is_ok(), "{:?}", check(job));

        // ACLs (skipped where the file system has none).
        if set_acl(
            &key,
            &[
                (USER_OBJ, 4, 0),
                (USER, 4, job.uid),
                (GROUP_OBJ, 0, 0),
                (MASK, 4, 0),
                (OTHER, 0, 0),
            ],
        ) {
            assert!(check(job).is_err(), "an ACL entry for the job's uid");
            set_acl(
                &key,
                &[
                    (USER_OBJ, 4, 0),
                    (GROUP_OBJ, 0, 0),
                    (GROUP, 4, job.gid),
                    (MASK, 4, 0),
                    (OTHER, 0, 0),
                ],
            );
            assert!(check(job).is_err(), "an ACL entry for the job's gid");
            set_acl(
                &key,
                &[
                    (USER_OBJ, 4, 0),
                    (USER, 4, job.uid),
                    (GROUP_OBJ, 0, 0),
                    (MASK, 0, 0),
                    (OTHER, 0, 0),
                ],
            );
            assert!(check(job).is_ok(), "masked out: {:?}", check(job));
            set_acl(
                &key,
                &[
                    (USER_OBJ, 4, 0),
                    (USER, 4, job.uid + 1),
                    (GROUP_OBJ, 0, 0),
                    (MASK, 4, 0),
                    (OTHER, 0, 0),
                ],
            );
            assert!(check(job).is_ok(), "another user's entry: {:?}", check(job));
            set_acl(
                &dir.0,
                &[
                    (USER_OBJ, 7, 0),
                    (USER, 7, job.uid),
                    (GROUP_OBJ, 5, 0),
                    (MASK, 7, 0),
                    (OTHER, 5, 0),
                ],
            );
            assert!(
                check(job).is_err(),
                "an ACL on the directory lets the job's uid write"
            );
            set_acl(
                &dir.0,
                &[(USER_OBJ, 7, 0), (GROUP_OBJ, 5, 0), (OTHER, 5, 0)],
            );
        } else {
            eprintln!("ACL cases skipped: no POSIX ACLs here");
        }
        chmod(&key, 0o400);
        chmod(&dir.0, 0o755);
        assert!(check(job).is_ok(), "{:?}", check(job));

        // A directory on the path the job user's group, or anyone, can write.
        let in_my_group = JobUser {
            uid: me + 1,
            gid: my_group,
        };
        chmod(&dir.0, 0o775);
        assert!(check(in_my_group).is_err(), "group-writable directory");
        chmod(&dir.0, 0o757);
        assert!(check(job).is_err(), "world-writable directory");
        // Sticky: the job user can't swap an entry it doesn't own.
        chmod(&dir.0, 0o1777);
        assert!(check(job).is_ok(), "sticky: {:?}", check(job));
        chmod(&dir.0, 0o755);
    }

    #[test]
    fn without_an_acl_the_owner_group_and_mode_bits_decide() {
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
        assert!(!grants(&meta(0o400), None, other, ACL_READ).unwrap());
        assert!(!grants(&meta(0o400), None, in_my_group, ACL_READ).unwrap());
        assert!(grants(&meta(0o440), None, in_my_group, ACL_READ).unwrap());
        assert!(!grants(&meta(0o440), None, other, ACL_READ).unwrap());
        assert!(grants(&meta(0o404), None, other, ACL_READ).unwrap());
        assert!(grants(&meta(0o000), None, owner, ACL_READ).unwrap());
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
