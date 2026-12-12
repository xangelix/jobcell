//! Files in the scratch dir, opened without following anything a job left
//! there.
//!
//! A job's work dir is the job's to change, and the job runs as the server's
//! user (or shares a group with it), so it can put a symbolic link, a FIFO or
//! a device where the server expects one of its own files. So every path
//! below the scratch dir is walked one component at a time with `O_NOFOLLOW`
//! (what `openat2`'s `RESOLVE_BENEATH | RESOLVE_NO_SYMLINKS` does, without
//! needing Linux 5.6 or a seccomp profile that allows it), only regular files
//! are read, opening never blocks, and the server writes only new files it
//! creates itself. The scratch dir itself is the operator's, and is trusted.

use std::ffi::{CString, OsStr};
use std::fs::File;
use std::io::{self, Read, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::ffi::OsStrExt;
use std::path::{Component, Path, PathBuf};

/// The permissions of a new file or directory: `mode` less the process's
/// umask, or exactly `mode` (set again on the new descriptor, so no umask
/// takes bits away, and a setgid bit stays).
#[derive(Clone, Copy, Debug)]
pub struct Perms {
    pub mode: u32,
    pub exact: bool,
}

impl Perms {
    pub const fn umask(mode: u32) -> Perms {
        Perms { mode, exact: false }
    }

    pub const fn exact(mode: u32) -> Perms {
        Perms { mode, exact: true }
    }

    fn apply(self, fd: &impl AsRawFd) -> io::Result<()> {
        if self.exact {
            // SAFETY: fchmod on a descriptor this module owns.
            cvt(unsafe { libc::fchmod(fd.as_raw_fd(), self.mode) })?;
        }
        Ok(())
    }
}

fn invalid(msg: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, msg)
}

fn cstr(name: &OsStr) -> io::Result<CString> {
    CString::new(name.as_bytes()).map_err(|_| invalid("a file name with a NUL byte"))
}

fn cvt(ret: libc::c_int) -> io::Result<libc::c_int> {
    if ret < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(ret)
    }
}

/// `openat(dir, name, flags | O_CLOEXEC, mode)`.
fn open_at(dir: RawFd, name: &OsStr, flags: libc::c_int, mode: u32) -> io::Result<OwnedFd> {
    let name = cstr(name)?;
    // SAFETY: `name` is a valid C string that outlives the call.
    let fd = cvt(unsafe { libc::openat(dir, name.as_ptr(), flags | libc::O_CLOEXEC, mode) })?;
    // SAFETY: `fd` was just opened and nothing else owns it.
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

/// The components of `rel`, which must all be plain names: no root, no
/// `.` or `..`.
fn names(rel: &Path) -> io::Result<Vec<&OsStr>> {
    rel.components()
        .map(|c| match c {
            Component::Normal(name) => Ok(name),
            _ => Err(invalid("not a plain relative path")),
        })
        .collect()
}

/// `root` (followed as given), then each of `names` as a directory that is
/// not a link. `O_PATH`: only search permission is needed.
fn walk(root: &Path, names: &[&OsStr]) -> io::Result<OwnedFd> {
    let mut dir = open_at(
        libc::AT_FDCWD,
        root.as_os_str(),
        libc::O_PATH | libc::O_DIRECTORY,
        0,
    )?;
    for name in names {
        // A link fails here (`O_PATH | O_NOFOLLOW` opens the link itself,
        // and `O_DIRECTORY` refuses it).
        dir = open_at(
            dir.as_raw_fd(),
            name,
            libc::O_PATH | libc::O_DIRECTORY | libc::O_NOFOLLOW,
            0,
        )?;
    }
    Ok(dir)
}

/// The directory that holds `root/rel`, and the last component's name.
fn parent<'r>(root: &Path, rel: &'r Path) -> io::Result<(OwnedFd, &'r OsStr)> {
    let mut names = names(rel)?;
    let last = names.pop().ok_or_else(|| invalid("an empty path"))?;
    Ok((walk(root, &names)?, last))
}

/// The regular file `root/rel`, opened for reading. A link anywhere in
/// `rel` is an error, and so is anything but a regular file at the end (a
/// directory, a FIFO, a device); opening it never blocks.
pub fn open_file(root: &Path, rel: &Path) -> io::Result<File> {
    let (dir, name) = parent(root, rel)?;
    let fd = open_at(
        dir.as_raw_fd(),
        name,
        libc::O_RDONLY | libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_NOCTTY,
        0,
    )?;
    let file = File::from(fd);
    if !file.metadata()?.file_type().is_file() {
        return Err(invalid("not a regular file"));
    }
    // Back to blocking reads (a regular file doesn't block anyway).
    // SAFETY: plain fcntl calls on an fd this function owns.
    let flags = cvt(unsafe { libc::fcntl(file.as_raw_fd(), libc::F_GETFL) })?;
    cvt(unsafe { libc::fcntl(file.as_raw_fd(), libc::F_SETFL, flags & !libc::O_NONBLOCK) })?;
    Ok(file)
}

/// The regular file `root/rel` if it holds at most `max` bytes (`Ok(None)`
/// if it holds more). Reads at most `max + 1` bytes, whatever the file
/// claims its size is.
pub fn read_capped(root: &Path, rel: &Path, max: u64) -> io::Result<Option<Vec<u8>>> {
    let mut bytes = Vec::new();
    open_file(root, rel)?
        .take(max.saturating_add(1))
        .read_to_end(&mut bytes)?;
    Ok((bytes.len() as u64 <= max).then_some(bytes))
}

/// Create the directory `root/rel`; its parent must exist. Fails if
/// anything is already there.
pub fn create_dir(root: &Path, rel: &Path, perms: Perms) -> io::Result<()> {
    let (dir, name) = parent(root, rel)?;
    let c = cstr(name)?;
    // SAFETY: `c` is a valid C string that outlives the call.
    cvt(unsafe { libc::mkdirat(dir.as_raw_fd(), c.as_ptr(), perms.mode) })?;
    if perms.exact {
        let made = open_at(
            dir.as_raw_fd(),
            name,
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW,
            0,
        )?;
        perms.apply(&made)?;
    }
    Ok(())
}

/// A new file `name` in `dir`, for writing and reading back (the log is
/// uploaded from the server's own handle). Whatever was at that name before
/// (a file, a link; not a directory) is removed first, never followed.
fn create_in(dir: &OwnedFd, name: &OsStr, perms: Perms) -> io::Result<File> {
    let mode = perms.mode;
    let flags = libc::O_RDWR | libc::O_CREAT | libc::O_EXCL | libc::O_NOFOLLOW;
    let fd = match open_at(dir.as_raw_fd(), name, flags, mode) {
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
            let c = cstr(name)?;
            // SAFETY: `c` is a valid C string that outlives the call.
            cvt(unsafe { libc::unlinkat(dir.as_raw_fd(), c.as_ptr(), 0) })?;
            open_at(dir.as_raw_fd(), name, flags, mode)?
        }
        other => other?,
    };
    perms.apply(&fd)?;
    Ok(File::from(fd))
}

/// Create the file `root/rel` for writing and reading (see [`create_in`]).
pub fn create_file(root: &Path, rel: &Path, perms: Perms) -> io::Result<File> {
    let (dir, name) = parent(root, rel)?;
    create_in(&dir, name, perms)
}

/// Write `bytes` to `root/rel` atomically: a new temp file beside it
/// (`name.tmp`), then a rename over it, so a reader never sees half a file.
pub fn replace_file(root: &Path, rel: &Path, bytes: &[u8], perms: Perms) -> io::Result<()> {
    let (dir, name) = parent(root, rel)?;
    let tmp = Path::new(name).with_extension("tmp");
    let mut file = create_in(&dir, tmp.as_os_str(), perms)?;
    file.write_all(bytes)?;
    drop(file);
    let (from, to) = (cstr(tmp.as_os_str())?, cstr(name)?);
    let fd = dir.as_raw_fd();
    // SAFETY: both are valid C strings that outlive the call.
    cvt(unsafe { libc::renameat(fd, from.as_ptr(), fd, to.as_ptr()) })?;
    Ok(())
}

/// The regular files below the directory `root/rel`, recursively, as
/// paths relative to it (`a/b.txt`), sorted. Links, FIFOs, devices and
/// sockets are skipped, a directory is entered only if it is one (not a
/// link to one), and names that aren't UTF-8 are skipped (and logged).
pub fn walk_files(root: &Path, rel: &Path) -> io::Result<Vec<String>> {
    let mut out = Vec::new();
    let mut stack = vec![PathBuf::new()];
    while let Some(sub) = stack.pop() {
        let mut parts = names(rel)?;
        parts.extend(names(&sub)?);
        let dir = walk(root, &parts)?;
        // The entries of exactly the directory `dir` holds, however its
        // path has changed since: through its descriptor.
        for entry in std::fs::read_dir(format!("/proc/self/fd/{}", dir.as_raw_fd()))? {
            let entry = entry?;
            let kind = entry.file_type()?;
            let path = sub.join(entry.file_name());
            if kind.is_dir() {
                stack.push(path);
            } else if kind.is_file() {
                match path.to_str() {
                    Some(name) => out.push(name.to_string()),
                    None => tracing::warn!("skipping non-UTF-8 output file {}", path.display()),
                }
            }
        }
    }
    out.sort();
    Ok(out)
}

/// Run blocking file work off the async runtime.
pub async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> io::Result<T> + Send + 'static,
) -> io::Result<T> {
    tokio::task::spawn_blocking(f)
        .await
        .map_err(io::Error::other)?
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testutil::TempDir;
    use std::os::unix::fs::symlink;

    #[test]
    fn reads_regular_files_and_refuses_everything_else() {
        let (root, outside) = (TempDir::new(), TempDir::new());
        let r = &root.0;
        std::fs::create_dir_all(r.join("job/sub")).unwrap();
        std::fs::write(r.join("job/sub/ok.txt"), "fine").unwrap();
        std::fs::write(outside.0.join("secret"), "secret").unwrap();
        symlink(outside.0.join("secret"), r.join("job/link")).unwrap();
        symlink(&outside.0, r.join("job/dirlink")).unwrap();
        symlink("/dev/zero", r.join("job/zero")).unwrap();
        let fifo = cstr(r.join("job/fifo").as_os_str()).unwrap();
        // SAFETY: a valid C string.
        assert_eq!(unsafe { libc::mkfifo(fifo.as_ptr(), 0o600) }, 0);

        let read = |rel: &str| read_capped(r, Path::new(rel), 16);
        assert_eq!(read("job/sub/ok.txt").unwrap().unwrap(), b"fine");
        for rel in [
            "job/link",
            "job/dirlink/secret",
            "job/zero",
            "job/fifo",
            "job/sub",
        ] {
            assert!(read(rel).is_err(), "{rel} was read");
        }
        for rel in ["../x", "/etc/passwd", "job/../job/sub/ok.txt", ""] {
            assert!(read(rel).is_err(), "{rel:?} was accepted");
        }
        // Too long: None, after reading at most max + 1 bytes.
        std::fs::write(r.join("job/big"), vec![b'x'; 100]).unwrap();
        assert_eq!(read("job/big").unwrap(), None);
    }

    #[test]
    fn creates_only_new_files_and_never_through_links() {
        let (root, outside) = (TempDir::new(), TempDir::new());
        let r = &root.0;
        create_dir(r, Path::new("job"), Perms::umask(0o755)).unwrap();
        assert!(
            create_dir(r, Path::new("job"), Perms::umask(0o755)).is_err(),
            "exists"
        );
        let target = outside.0.join("target");
        std::fs::write(&target, "untouched").unwrap();
        symlink(&target, r.join("job/params.json")).unwrap();
        create_file(r, Path::new("job/params.json"), Perms::umask(0o644))
            .unwrap()
            .write_all(b"{}")
            .unwrap();
        assert_eq!(std::fs::read_to_string(&target).unwrap(), "untouched");
        assert_eq!(std::fs::read(r.join("job/params.json")).unwrap(), b"{}");

        symlink(&target, r.join("job/progress.tmp")).unwrap();
        replace_file(
            r,
            Path::new("job/progress.json"),
            b"{\"a\":1}",
            Perms::umask(0o644),
        )
        .unwrap();
        assert_eq!(std::fs::read_to_string(&target).unwrap(), "untouched");
        assert_eq!(
            std::fs::read(r.join("job/progress.json")).unwrap(),
            b"{\"a\":1}"
        );

        symlink(&outside.0, r.join("job/in")).unwrap();
        assert!(create_file(r, Path::new("job/in/x"), Perms::umask(0o644)).is_err());
        assert!(create_dir(r, Path::new("job/in/x"), Perms::umask(0o755)).is_err());
        assert!(!outside.0.join("x").exists());
    }

    /// N6: exact permissions don't depend on the process's umask (which a
    /// `JOB_USER` server no longer changes), and keep a setgid bit.
    #[test]
    fn exact_permissions_ignore_the_umask() {
        use std::os::unix::fs::PermissionsExt;
        let root = TempDir::new();
        let r = &root.0;
        create_dir(r, Path::new("job"), Perms::exact(0o2770)).unwrap();
        create_file(r, Path::new("job/f"), Perms::exact(0o660)).unwrap();
        replace_file(r, Path::new("job/p.json"), b"{}", Perms::exact(0o660)).unwrap();
        let mode =
            |rel: &str| std::fs::metadata(r.join(rel)).unwrap().permissions().mode() & 0o7777;
        assert_eq!(mode("job"), 0o2770);
        assert_eq!(mode("job/f"), 0o660);
        assert_eq!(mode("job/p.json"), 0o660);
    }

    #[test]
    fn walks_regular_files_only() {
        let (root, outside) = (TempDir::new(), TempDir::new());
        let r = &root.0;
        std::fs::create_dir_all(r.join("out/a/b")).unwrap();
        std::fs::write(r.join("out/top.txt"), "1").unwrap();
        std::fs::write(r.join("out/a/b/deep.txt"), "2").unwrap();
        std::fs::write(outside.0.join("secret"), "3").unwrap();
        symlink(outside.0.join("secret"), r.join("out/link")).unwrap();
        symlink(&outside.0, r.join("out/a/dirlink")).unwrap();
        assert_eq!(
            walk_files(r, Path::new("out")).unwrap(),
            ["a/b/deep.txt", "top.txt"]
        );
        // The output dir itself must not be a link either.
        symlink(r.join("out"), r.join("out2")).unwrap();
        assert!(walk_files(r, Path::new("out2")).is_err());
    }
}
