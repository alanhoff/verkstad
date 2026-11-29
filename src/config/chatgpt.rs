use anyhow::{Context, Result, ensure};
use rustix::{fs as unix, io::Errno};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    fs::{File, Metadata},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
};

pub(crate) const CREDENTIAL: &str = "auth.json";
pub(crate) const CONTAINER_DIRECTORY: &str = "/home/verkstad/.codex-auth";
pub(crate) const CONTAINER_CREDENTIAL: &str = "/home/verkstad/.codex-auth/auth.json";
pub(crate) const FILE_STORAGE: &str = "cli_auth_credentials_store=\"file\"";
pub(crate) const AUTH_ENV: [&str; 3] = ["CODEX_API_KEY", "OPENAI_API_KEY", "CODEX_ACCESS_TOKEN"];

pub(crate) fn profiles_root(database: &Path) -> PathBuf {
    database.with_added_extension("profiles")
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(transparent)]
pub(crate) struct ChatgptDirectory(pub(crate) PathBuf);

impl ChatgptDirectory {
    pub(crate) fn for_profile(database: &Path, profile: &str) -> Self {
        Self(profiles_root(database).join(profile))
    }

    pub(crate) fn read_login(&self, uid: u32) -> Result<Value> {
        let document = self.read_document(uid)?;
        validate_login(&document)?;
        Ok(document)
    }

    pub(crate) fn read_document(&self, uid: u32) -> Result<Value> {
        serde_json::from_reader(self.open_credential(uid)?)
            .map_err(|_| anyhow::anyhow!("ChatGPT credential file must be valid Codex auth JSON"))
    }

    pub(crate) fn open_directory(&self, uid: u32) -> Result<File> {
        let path = &self.0;
        ensure!(
            path.is_absolute() && path.canonicalize()? == *path,
            "expected a canonical ChatGPT credential directory"
        );

        let dir = File::from(unix::open(
            path,
            unix::OFlags::RDONLY
                | unix::OFlags::DIRECTORY
                | unix::OFlags::NOFOLLOW
                | unix::OFlags::CLOEXEC,
            unix::Mode::empty(),
        )?);
        ensure!(
            private_to_uid(&dir.metadata()?, uid, 0o700),
            "ChatGPT credential directory must be private and writable by UID {uid}"
        );
        Ok(dir)
    }

    pub(crate) fn open_credential(&self, uid: u32) -> Result<File> {
        let dir = self
            .open_directory(uid)
            .context("open ChatGPT credential directory")?;
        let flags = unix::OFlags::RDWR
            | unix::OFlags::NOFOLLOW
            | unix::OFlags::NONBLOCK
            | unix::OFlags::CLOEXEC;
        match unix::openat(&dir, "auth.json.lock", flags, unix::Mode::empty()) {
            Ok(lock) => {
                check_file(&File::from(lock), uid).context("validate Codex auth.json.lock")?
            }
            Err(Errno::NOENT) => {}
            Err(err) => return Err(err).context("open Codex auth.json.lock"),
        }
        let credential = File::from(
            unix::openat(&dir, CREDENTIAL, flags, unix::Mode::empty())
                .context("open Codex auth.json")?,
        );
        check_file(&credential, uid).context("validate Codex auth.json")?;
        Ok(credential)
    }
}

pub(crate) fn validate_login(document: &Value) -> Result<()> {
    let has_token = |field: &str| {
        document
            .pointer(field)
            .and_then(Value::as_str)
            .is_some_and(|s| !s.trim().is_empty())
    };
    ensure!(
        document["auth_mode"] == "chatgpt"
            && [
                "OPENAI_API_KEY",
                "personal_access_token",
                "bedrock_api_key",
                "bedrock_access_keys"
            ]
            .iter()
            .all(|field| document.get(field).is_none_or(Value::is_null))
            && [
                "/tokens/id_token",
                "/tokens/access_token",
                "/tokens/refresh_token"
            ]
            .into_iter()
            .all(has_token),
        "expected a Codex ChatGPT login with refresh credentials"
    );
    Ok(())
}

fn private_to_uid(metadata: &Metadata, uid: u32, required: u32) -> bool {
    metadata.uid() == uid && metadata.mode() & (required | 0o077) == required
}

fn check_file(file: &File, uid: u32) -> Result<()> {
    let metadata = file.metadata()?;
    ensure!(
        metadata.is_file() && metadata.nlink() == 1 && private_to_uid(&metadata, uid, 0o600),
        "expected a private single-link regular file writable by job UID {uid}"
    );
    Ok(())
}

#[cfg(test)]
pub(crate) fn test_login(database: &Path, profile: &str) -> Result<ChatgptDirectory> {
    use std::{fs, os::unix::fs::PermissionsExt};

    let directory = ChatgptDirectory::for_profile(database, profile);
    fs::create_dir_all(&directory.0)?;
    fs::set_permissions(&directory.0, fs::Permissions::from_mode(0o700))?;
    let auth = directory.0.join(CREDENTIAL);
    fs::write(&auth, TEST_LOGIN)?;
    fs::set_permissions(&auth, fs::Permissions::from_mode(0o600))?;
    Ok(directory)
}

#[cfg(test)]
const TEST_LOGIN: &str = r#"{"auth_mode":"chatgpt","OPENAI_API_KEY":null,"tokens":{"id_token":"fixture-id-token","access_token":"initial-access-token","refresh_token":"fixture-refresh-token"}}"#;

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        fs,
        os::unix::fs::{PermissionsExt, symlink},
    };

    #[test]
    fn chatgpt_requires_a_private_writable_login() -> Result<()> {
        let home = tempfile::tempdir()?;
        let login = test_login(&home.path().join("db"), "codex")?;
        let uid = rustix::process::geteuid().as_raw();
        let auth = login.0.join(CREDENTIAL);
        assert_eq!(
            login.read_login(uid)?["tokens"]["access_token"],
            "initial-access-token"
        );
        fs::write(&auth, r#"{"OPENAI_API_KEY":"fixture-api-key"}"#)?;
        let error = login.read_login(uid).unwrap_err().to_string();
        assert!(error.contains("ChatGPT login"));
        assert!(!error.contains("fixture-api-key"));
        fs::write(&auth, TEST_LOGIN)?;
        fs::set_permissions(&auth, fs::Permissions::from_mode(0o644))?;
        assert!(login.read_login(uid).is_err());
        fs::set_permissions(&auth, fs::Permissions::from_mode(0o600))?;
        let alias = login.0.join("unexpected-link");
        fs::hard_link(&auth, &alias)?;
        assert!(login.read_login(uid).is_err());
        fs::remove_file(alias)?;
        let lock = login.0.join("auth.json.lock");
        symlink(&auth, &lock)?;
        assert!(login.read_login(uid).is_err());
        fs::remove_file(lock)?;
        let outside = home.path().join("elsewhere.json");
        fs::rename(&auth, &outside)?;
        symlink(&outside, &auth)?;
        assert!(login.read_login(uid).is_err());
        Ok(())
    }
}
