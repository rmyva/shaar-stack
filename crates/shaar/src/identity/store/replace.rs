//! Replacing a configuration or allowlist file through a temporary file and a rename.
//!
//! On Unix the replaced file and its backup keep the owner, group and permission bits of the
//! file they replace; when the owner or the group cannot be kept, the replacement is refused
//! and the old file stays.

use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

use super::OwnerStep;
use crate::identity::IdentityError;

/// The file a replacement of `path` acts on: the file itself, or, for a symbolic link, the
/// link's target (followed once, so the link stays and no temporary file lies beside the link).
pub(super) fn replacement_target(path: &Path) -> Result<PathBuf, IdentityError> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_symlink() => Ok(std::fs::canonicalize(path)?),
        _ => Ok(path.to_path_buf()),
    }
}

/// Applies the owner and group of the file being replaced to a newly created file.
#[cfg(unix)]
pub(super) fn keep_owner(file: &File, wanted: &std::fs::Metadata) -> io::Result<()> {
    use std::os::unix::fs::MetadataExt;
    let own = file.metadata()?;
    let owner = (own.uid() != wanted.uid()).then_some(wanted.uid());
    let group = (own.gid() != wanted.gid()).then_some(wanted.gid());
    if owner.is_some() || group.is_some() {
        std::os::unix::fs::fchown(file, owner, group)?;
    }
    Ok(())
}

/// Applies the owner and group of the file being replaced to a newly created file.
#[cfg(not(unix))]
pub(super) fn keep_owner(_file: &File, _wanted: &std::fs::Metadata) -> io::Result<()> {
    Ok(())
}

/// Gives a newly created staged file the owner and group of the key file it replaces.
#[cfg(unix)]
pub(super) fn keep_target_owner(file: &File, target: &Path, keep: OwnerStep) -> io::Result<()> {
    match std::fs::metadata(target) {
        Ok(wanted) => keep(file, &wanted),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

/// Writes `text` to `path` through a temporary file of its own in the target's directory and a
/// rename, so a reader never sees a half-written file; the previous content is kept as
/// `<target>.bak` when `backup` is set. A symbolic link is followed once: the target is written
/// and the link stays, with the temporary and backup files beside the target. Returns the
/// written target path. Two read-edit-write commands on one file are not serialized: the later
/// rename wins. On Unix an existing file keeps its owner, group and permission bits, and neither
/// the temporary file nor the backup is more open than it; when the owner or the group cannot be
/// kept, the write is refused and the old file stays. Windows access lists are not copied.
pub async fn write_replacing(path: &Path, text: String, backup: bool) -> io::Result<PathBuf> {
    replace_at(path, text, backup, keep_owner).await
}

/// Like [`write_replacing`], with the step that applies the owner and group of the old file.
#[cfg(all(test, unix))]
pub async fn write_replacing_with(
    path: &Path,
    text: String,
    backup: bool,
    keep: OwnerStep,
) -> io::Result<PathBuf> {
    replace_at(path, text, backup, keep).await
}

async fn replace_at(
    path: &Path,
    text: String,
    backup: bool,
    keep: OwnerStep,
) -> io::Result<PathBuf> {
    let path = path.to_path_buf();
    tokio::task::spawn_blocking(move || {
        let target = replacement_target(&path).map_err(into_io)?;
        let sibling = |suffix: &str| -> PathBuf {
            let mut name = target.file_name().unwrap_or_default().to_os_string();
            name.push(suffix);
            target.with_file_name(name)
        };
        // One name per writer, so that writers never touch each other's temporary file.
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let unique = |suffix: &str| -> PathBuf {
            let number = NEXT.fetch_add(1, Ordering::Relaxed);
            sibling(&format!("{suffix}.{}.{number}.tmp", std::process::id()))
        };
        if backup && target.exists() {
            let previous = sibling(".bak");
            refuse_own_backup(&target, &previous)?;
            #[cfg(unix)]
            {
                // Built beside the old backup and renamed over it: a failure leaves that one,
                // and the new backup never has the old mode.
                let fresh = unique(".bak");
                write_backup(&target, &fresh, keep)?;
                if let Err(error) = std::fs::rename(&fresh, &previous) {
                    let _ = std::fs::remove_file(&fresh);
                    return Err(error);
                }
            }
            #[cfg(not(unix))]
            std::fs::copy(&target, &previous)?;
        }
        let temporary = unique("");
        install(&temporary, &target, text.as_bytes(), keep)?;
        super::sync_parent(&target);
        Ok::<PathBuf, io::Error>(target)
    })
    .await
    .map_err(io::Error::other)?
}

/// Refuses a backup name that leads to the edited file itself, as a link does that the file is
/// edited through: writing the backup would replace it.
fn refuse_own_backup(target: &Path, backup: &Path) -> io::Result<()> {
    let leads_to = (std::fs::canonicalize(backup), std::fs::canonicalize(target));
    if matches!(leads_to, (Ok(backup), Ok(target)) if backup == target) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "the backup name leads to the edited file",
        ));
    }
    Ok(())
}

fn into_io(error: IdentityError) -> io::Error {
    match error {
        IdentityError::Io(error) => error,
        other => io::Error::other(other),
    }
}

/// Copies the old file to `previous` as a new owner-only file, keeping its owner, group and
/// permission bits; on a failure the partial backup is removed.
#[cfg(unix)]
fn write_backup(target: &Path, previous: &Path, keep: OwnerStep) -> io::Result<()> {
    use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
    let wanted = std::fs::metadata(target)?;
    let mode = wanted.permissions().mode() & 0o777;
    let mut source = File::open(target)?;
    let mut backup = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(previous)?;
    let copied = io::copy(&mut source, &mut backup).and_then(|_| {
        keep(&backup, &wanted)?;
        backup.set_permissions(std::fs::Permissions::from_mode(mode))
    });
    drop(backup);
    if copied.is_err() {
        let _ = std::fs::remove_file(previous);
    }
    copied
}

/// Creates `temporary`, fills and flushes it, and renames it over `path`; on a failure the
/// temporary file is removed and `path` is left as it was.
fn install(temporary: &Path, path: &Path, bytes: &[u8], keep: OwnerStep) -> io::Result<()> {
    use std::io::Write;
    #[cfg(unix)]
    use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
    #[cfg(not(unix))]
    let _ = keep;
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    let kept = {
        match std::fs::metadata(path) {
            Ok(metadata) => {
                let mode = metadata.permissions().mode() & 0o777;
                options.mode(mode & 0o600);
                Some(metadata)
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => None,
            Err(error) => return Err(error),
        }
    };
    let mut file = options.open(temporary)?;
    let written = file.write_all(bytes).and_then(|()| {
        #[cfg(unix)]
        if let Some(old) = kept.as_ref() {
            keep(&file, old)?;
            file.set_permissions(std::fs::Permissions::from_mode(
                old.permissions().mode() & 0o777,
            ))?;
        }
        file.sync_all()
    });
    drop(file);
    let installed = written.and_then(|()| std::fs::rename(temporary, path));
    if installed.is_err() {
        let _ = std::fs::remove_file(temporary);
    }
    installed
}
