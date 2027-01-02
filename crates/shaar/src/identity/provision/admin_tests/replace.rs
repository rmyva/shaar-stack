//! The replacement of a file: what a failure leaves behind, and the Unix permission bits.

use super::*;

/// The names in `dir`, sorted.
fn names(dir: &std::path::Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

#[tokio::test]
async fn a_failed_replacement_leaves_the_target_and_no_temporary_file() {
    let dir = fixture("replace-failed");
    // A directory cannot be replaced by a file, so the rename fails after the write.
    let path = dir.join("taken");
    std::fs::create_dir(&path).unwrap();
    std::fs::write(path.join("inside"), "kept").unwrap();
    write_replacing(&path, "new\n".to_owned(), false)
        .await
        .unwrap_err();
    assert_eq!(
        std::fs::read_to_string(path.join("inside")).unwrap(),
        "kept"
    );
    assert_eq!(names(&dir), ["taken"]);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_replacement_leaves_the_temporary_file_of_another_writer_alone() {
    let dir = fixture("replace-foreign");
    let path = dir.join("server.ktav");
    std::fs::write(dir.join("server.ktav.tmp"), "theirs").unwrap();
    for text in ["one\n", "two\n"] {
        let _ = write_replacing(&path, text.to_owned(), false)
            .await
            .unwrap();
    }
    assert_eq!(std::fs::read_to_string(&path).unwrap(), "two\n");
    assert_eq!(
        std::fs::read_to_string(dir.join("server.ktav.tmp")).unwrap(),
        "theirs"
    );
    assert_eq!(names(&dir), ["server.ktav", "server.ktav.tmp"]);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Unix only: Windows may refuse one of two renames onto the same file at once.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replacements_at_once_all_succeed_and_leave_one_whole_file() {
    let dir = fixture("replace-at-once");
    let path = dir.join("server.ktav");
    let texts: Vec<String> = (0..16).map(|n| format!("{n}\n").repeat(512)).collect();
    let mut writers = tokio::task::JoinSet::new();
    for text in texts.clone() {
        let path = path.clone();
        writers.spawn(async move { write_replacing(&path, text, false).await.map(|_| ()) });
    }
    while let Some(written) = writers.join_next().await {
        written.unwrap().unwrap();
    }
    assert!(texts.contains(&std::fs::read_to_string(&path).unwrap()));
    assert_eq!(names(&dir), ["server.ktav"]);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_bare_file_name_is_flushed_into_the_current_directory() {
    use std::path::Path;

    use crate::identity::store::parent_of;

    assert_eq!(parent_of(Path::new("server.ktav")), Path::new("."));
    assert_eq!(parent_of(Path::new("conf/server.ktav")), Path::new("conf"));
}

#[cfg(unix)]
mod modes {
    use std::os::unix::fs::PermissionsExt;
    use std::path::Path;

    use super::*;

    fn set_mode(path: &Path, mode: u32) {
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
    }

    fn mode(path: &Path) -> u32 {
        std::fs::metadata(path).unwrap().permissions().mode() & 0o777
    }

    /// Replaces a file of mode `original`, with a world-readable backup left over from
    /// before: the new file and the backup both end with `original`.
    async fn keeps(name: &str, original: u32) {
        let dir = fixture(name);
        let path = dir.join("server.ktav");
        let backup = dir.join("server.ktav.bak");
        std::fs::write(&path, "one\n").unwrap();
        set_mode(&path, original);
        std::fs::write(&backup, "stale\n").unwrap();
        set_mode(&backup, 0o666);
        let _ = write_replacing(&path, "two\n".to_owned(), true)
            .await
            .unwrap();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "two\n");
        assert_eq!(mode(&path), original);
        assert_eq!(std::fs::read_to_string(&backup).unwrap(), "one\n");
        assert_eq!(mode(&backup), original, "the backup is not more open");
        assert_eq!(names(&dir), ["server.ktav", "server.ktav.bak"]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn an_owner_only_file_stays_owner_only() {
        keeps("mode-0600", 0o600).await;
    }

    #[tokio::test]
    async fn a_group_readable_file_stays_group_readable() {
        keeps("mode-0640", 0o640).await;
    }

    #[tokio::test]
    async fn a_read_only_file_stays_read_only() {
        keeps("mode-0400", 0o400).await;
    }

    fn deny(_: &std::fs::File, _: &std::fs::Metadata) -> std::io::Result<()> {
        Err(std::io::Error::from(std::io::ErrorKind::PermissionDenied))
    }

    #[tokio::test]
    async fn refused_owner_or_group_leaves_the_file_and_backup_untouched() {
        use crate::identity::store::write_replacing_with;

        let dir = fixture("mode-denied");
        let path = dir.join("server.ktav");
        let backup = dir.join("server.ktav.bak");
        std::fs::write(&path, "one\n").unwrap();
        set_mode(&path, 0o640);
        let error = write_replacing_with(&path, "two\n".to_owned(), false, deny)
            .await
            .unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::PermissionDenied);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "one\n");
        assert_eq!(mode(&path), 0o640);
        assert_eq!(names(&dir), ["server.ktav"]);
        std::fs::write(&backup, "older\n").unwrap();
        let error = write_replacing_with(&path, "two\n".to_owned(), true, deny)
            .await
            .unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::PermissionDenied);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "one\n");
        assert_eq!(mode(&path), 0o640);
        assert_eq!(std::fs::read_to_string(&backup).unwrap(), "older\n");
        assert_eq!(names(&dir), ["server.ktav", "server.ktav.bak"]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_replaced_file_and_its_backup_keep_a_supplementary_group() {
        use std::os::unix::fs::{MetadataExt, chown};

        let dir = fixture("mode-supplementary");
        let path = dir.join("server.ktav");
        let backup = dir.join("server.ktav.bak");
        std::fs::write(&path, "one\n").unwrap();
        set_mode(&path, 0o640);
        let current_gid = std::fs::metadata(&path).unwrap().gid();
        let status = std::fs::read_to_string("/proc/self/status").unwrap();
        let line = status
            .lines()
            .find(|line| line.starts_with("Groups:"))
            .unwrap();
        let groups: Vec<u32> = line["Groups:".len()..]
            .split_whitespace()
            .map(|gid| gid.parse().unwrap())
            .collect();
        let other_gid = groups
            .iter()
            .copied()
            .find(|&gid| gid != current_gid)
            .unwrap_or_else(|| {
                panic!("no supplementary group available on this runner (groups: {groups:?})")
            });
        chown(&path, None, Some(other_gid)).unwrap();
        assert_eq!(std::fs::metadata(&path).unwrap().gid(), other_gid);
        let _ = write_replacing(&path, "two\n".to_owned(), true)
            .await
            .unwrap();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "two\n");
        assert_eq!(std::fs::read_to_string(&backup).unwrap(), "one\n");
        for file in [&path, &backup] {
            let metadata = std::fs::metadata(file).unwrap();
            assert_eq!(metadata.gid(), other_gid);
            assert_eq!(mode(file), 0o640);
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[cfg(unix)]
mod links {
    use super::*;

    const CONFIG: &str =
        "target: 127.0.0.1:8080\nkey_file:: server.key\nallowlist_path:: allowed.txt\n";

    #[tokio::test]
    async fn an_edit_through_a_link_with_the_backup_name_is_refused() {
        let dir = fixture("backup-name-link");
        let target = dir.join("server.ktav");
        std::fs::write(&target, CONFIG).unwrap();
        let link = dir.join("server.ktav.bak");
        std::os::unix::fs::symlink(&target, &link).unwrap();
        let error = write_replacing(&link, "two\n".to_owned(), true)
            .await
            .unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
        assert!(
            std::fs::symlink_metadata(&link)
                .unwrap()
                .file_type()
                .is_symlink()
        );
        assert_eq!(std::fs::read_to_string(&target).unwrap(), CONFIG);
        assert_eq!(names(&dir), ["server.ktav", "server.ktav.bak"]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn config_command_changes_the_target_of_a_symlink_and_names_its_backup() {
        let here = fixture("config-link-here");
        let there = fixture("config-link-there");
        let target = there.join("real.ktav");
        std::fs::write(&target, CONFIG).unwrap();
        let link = here.join("server.ktav");
        std::os::unix::fs::symlink(&target, &link).unwrap();
        let done = config_command(
            Role::Server,
            &link,
            ConfigAction::Set {
                key: "target".to_owned(),
                value: "127.0.0.1:9000".to_owned(),
            },
        )
        .await
        .unwrap();
        assert!(
            std::fs::symlink_metadata(&link)
                .unwrap()
                .file_type()
                .is_symlink()
        );
        let written = std::fs::read_to_string(&target).unwrap();
        assert!(written.contains("127.0.0.1:9000"), "{written}");
        assert_eq!(
            std::fs::read_to_string(there.join("real.ktav.bak")).unwrap(),
            CONFIG
        );
        assert!(!here.join("server.ktav.bak").exists());
        assert_eq!(names(&here), ["server.ktav"]);
        assert_eq!(names(&there), ["real.ktav", "real.ktav.bak"]);
        assert_eq!(
            done[1],
            format!(
                "previous content kept as {}.bak",
                std::fs::canonicalize(&target).unwrap().display()
            )
        );
        let _ = std::fs::remove_dir_all(&here);
        let _ = std::fs::remove_dir_all(&there);
    }

    #[tokio::test]
    async fn allowlist_command_changes_the_target_of_a_symlink_and_names_its_backup() {
        let here = fixture("allow-link-here");
        let there = fixture("allow-link-there");
        let mut seed = [0u8; 32];
        seed[..4].copy_from_slice(b"alw1");
        let key = crate::identity::PeerKey::of(&crate::identity::Identity::from_seed(seed));
        let key_text = key.to_string();
        let original = format!("# clients\n{key_text}\n");
        let target = there.join("shared.txt");
        std::fs::write(&target, &original).unwrap();
        let link = here.join("allowed.txt");
        std::os::unix::fs::symlink(&target, &link).unwrap();
        let removed = crate::startup::facade::allowlist_command(
            &link,
            crate::startup::facade::AllowAction::Remove(vec![key]),
        )
        .await
        .unwrap();
        assert!(
            std::fs::symlink_metadata(&link)
                .unwrap()
                .file_type()
                .is_symlink()
        );
        let written = std::fs::read_to_string(&target).unwrap();
        assert_eq!(written, "# clients\n");
        assert!(!written.contains(&key_text));
        assert_eq!(
            std::fs::read_to_string(there.join("shared.txt.bak")).unwrap(),
            original
        );
        assert!(!here.join("allowed.txt.bak").exists());
        assert_eq!(names(&here), ["allowed.txt"]);
        assert_eq!(names(&there), ["shared.txt", "shared.txt.bak"]);
        assert_eq!(removed.len(), 2);
        assert_eq!(
            removed[1],
            format!(
                "note: restart the server to apply; previous content kept as {}.bak",
                std::fs::canonicalize(&target).unwrap().display()
            )
        );
        let _ = std::fs::remove_dir_all(&here);
        let _ = std::fs::remove_dir_all(&there);
    }
}
