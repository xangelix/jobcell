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
//!
//! A job still runs as the server's own user, so it can read any file the
//! server can read, signal the server, and reach other jobs' scratch dirs.
//! README, "Security", spells that out.

use std::ffi::OsStr;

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
