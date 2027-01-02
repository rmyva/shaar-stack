#![forbid(unsafe_code)]
//! Ownership, group and permission tests for key file replacement on Unix.

use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

struct Fixture(PathBuf);

impl Fixture {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::current_dir()
            .expect("current directory")
            .join("target/identity-key-owner-fixtures")
            .join(format!(
                "{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
        std::fs::create_dir_all(&path).expect("fixture directory");
        Self(path)
    }

    fn join(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Cheap enough to derive keys many times in a debug build.
const FAST: KeyCost = KeyCost {
    memory_kib: 19456,
    passes: 2,
    lanes: 1,
};

#[tokio::test]
async fn key_claim_refuses_when_owner_cannot_be_kept_and_leaves_old_key_untouched() {
    let dir = Fixture::new();
    let key = dir.join("key");
    let identity = Identity::create_new(&key).await.unwrap();
    let before = std::fs::read(&key).unwrap();
    fn deny(_: &std::fs::File, _: &std::fs::Metadata) -> std::io::Result<()> {
        Err(std::io::Error::from(std::io::ErrorKind::PermissionDenied))
    }
    let err = store::claim_staged_with(&key, deny)
        .err()
        .expect("the claim must be refused");
    assert!(matches!(
        err,
        IdentityError::Io(io) if io.kind() == std::io::ErrorKind::PermissionDenied
    ));
    assert!(!dir.join("key.new").exists());
    assert_eq!(std::fs::read(&key).unwrap(), before);
    assert_eq!(
        Identity::load(&key).await.unwrap().public_key_bytes(),
        identity.public_key_bytes()
    );
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn encrypt_key_keeps_a_supplementary_group() {
    use std::os::unix::fs::{MetadataExt, PermissionsExt, chown};

    let dir = Fixture::new();
    let key = dir.join("key");
    let mut seed = [0u8; 32];
    seed[..4].copy_from_slice(b"kyo1");
    let identity = Identity::from_seed(seed);
    Identity::import_text(&key, &identity.export_text().unwrap())
        .await
        .unwrap();
    let current_gid = std::fs::metadata(&key).unwrap().gid();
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
    chown(&key, None, Some(other_gid)).unwrap();
    encrypt_key(&key, "pw", FAST).await.unwrap();
    let metadata = std::fs::metadata(&key).unwrap();
    assert_eq!(metadata.gid(), other_gid);
    assert_eq!(metadata.permissions().mode() & 0o777, 0o600);
    assert!(!dir.join("key.new").exists());
}
