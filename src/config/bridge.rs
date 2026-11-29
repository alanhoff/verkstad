use anyhow::{Context, Result, ensure};
use rustix::{fs as unix, io::Errno};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    fs::{self, File, Metadata},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
};

const DIRECTORY: &str = ".codex/verkstad-auth";
pub(crate) const CREDENTIAL: &str = "auth.json";
pub(crate) const CONTAINER_DIRECTORY: &str = "/home/verkstad/.codex-auth";
pub(crate) const CONTAINER_CREDENTIAL: &str = "/home/verkstad/.codex-auth/auth.json";

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(transparent)]
pub(crate) struct BridgeDirectory(pub(crate) PathBuf);

impl BridgeDirectory {
    pub(crate) fn for_supervisor() -> Result<Self> {
        let home = std::env::home_dir().context("bridge authentication requires a host home")?;
        Self::for_home(&home)
    }

    pub(crate) fn for_home(home: &Path) -> Result<Self> {
        ensure!(
            home.is_absolute(),
            "bridge authentication requires an absolute host home"
        );
        Ok(Self(
            home.canonicalize()
                .context("resolve host home")?
                .join(DIRECTORY),
        ))
    }

    pub(crate) fn read_login(&self, uid: u32) -> Result<Value> {
        let document = self.read_document(uid)?;
        let has_token = |field: &str| {
            document
                .pointer(field)
                .and_then(Value::as_str)
                .is_some_and(|s| !s.trim().is_empty())
        };
        let mode = document.get("auth_mode").filter(|mode| !mode.is_null());
        ensure!(
            mode.is_none_or(|mode| mode.as_str() == Some("chatgpt"))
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
            "bridge authentication requires a file-based Codex ChatGPT login with refresh credentials"
        );
        Ok(document)
    }

    pub(crate) fn read_document(&self, uid: u32) -> Result<Value> {
        serde_json::from_reader(self.open_credential(uid)?)
            .map_err(|_| anyhow::anyhow!("bridge credential file must be valid Codex auth JSON"))
    }

    pub(crate) fn open_credential(&self, uid: u32) -> Result<File> {
        self.open_checked(uid).context(
            "invalid Codex bridge credential layout (see Codex bridge authentication in docs/setup.md)",
        )
    }

    fn open_checked(&self, uid: u32) -> Result<File> {
        let path = &self.0;
        ensure!(
            path.is_absolute() && path.ends_with(DIRECTORY) && path.canonicalize()? == *path,
            "expected a canonical bridge directory at ~/.codex/verkstad-auth"
        );
        let codex_home = path.parent().context("missing host Codex home")?;
        let link = fs::read_link(codex_home.join(CREDENTIAL))
            .context("read ~/.codex/auth.json symlink")?;
        ensure!(
            codex_home.join(link) == path.join(CREDENTIAL),
            "~/.codex/auth.json must link to verkstad-auth/auth.json"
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
            "bridge directory must be private and writable by job UID {uid}"
        );
        let flags = unix::OFlags::RDWR
            | unix::OFlags::NOFOLLOW
            | unix::OFlags::NONBLOCK
            | unix::OFlags::CLOEXEC;
        match unix::openat(&dir, "auth.json.lock", flags, unix::Mode::empty()) {
            Ok(lock) => check_file(&File::from(lock), uid)
                .context("validate Codex bridge auth.json.lock")?,
            Err(Errno::NOENT) => {}
            Err(err) => return Err(err).context("open Codex bridge auth.json.lock"),
        }
        let credential = File::from(
            unix::openat(&dir, CREDENTIAL, flags, unix::Mode::empty())
                .context("open Codex bridge auth.json")?,
        );
        check_file(&credential, uid).context("validate Codex bridge auth.json")?;
        Ok(credential)
    }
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
pub(crate) fn test_login(home: &Path) -> Result<BridgeDirectory> {
    use std::os::unix::fs::{PermissionsExt, symlink};

    let bridge = BridgeDirectory::for_home(home)?;
    fs::create_dir_all(&bridge.0)?;
    fs::set_permissions(&bridge.0, fs::Permissions::from_mode(0o700))?;
    let auth = bridge.0.join(CREDENTIAL);
    fs::write(&auth, TEST_LOGIN)?;
    fs::set_permissions(&auth, fs::Permissions::from_mode(0o600))?;
    symlink(
        "verkstad-auth/auth.json",
        home.join(".codex").join(CREDENTIAL),
    )?;
    Ok(bridge)
}

#[cfg(test)]
const TEST_LOGIN: &str = r#"{"auth_mode":"chatgpt","OPENAI_API_KEY":null,"tokens":{"id_token":"fixture-id-token","access_token":"initial-access-token","refresh_token":"fixture-refresh-token"}}"#;

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::{PermissionsExt, symlink};

    #[test]
    fn bridge_requires_a_private_writable_chatgpt_login() -> Result<()> {
        let home = tempfile::tempdir()?;
        let bridge = test_login(home.path())?;
        let uid = rustix::process::geteuid().as_raw();
        let auth = bridge.0.join(CREDENTIAL);
        assert_eq!(
            bridge.read_login(uid)?["tokens"]["access_token"],
            "initial-access-token"
        );
        fs::write(&auth, TEST_LOGIN.replace(r#""auth_mode":"chatgpt","#, ""))?;
        assert!(bridge.read_login(uid).is_ok());
        fs::write(&auth, r#"{"OPENAI_API_KEY":"fixture-api-key"}"#)?;
        let error = bridge.read_login(uid).unwrap_err().to_string();
        assert!(error.contains("ChatGPT login"));
        assert!(!error.contains("fixture-api-key"));
        fs::write(&auth, TEST_LOGIN)?;
        fs::set_permissions(&auth, fs::Permissions::from_mode(0o644))?;
        assert!(bridge.read_login(uid).is_err());
        fs::set_permissions(&auth, fs::Permissions::from_mode(0o600))?;
        let alias = bridge.0.join("unexpected-link");
        fs::hard_link(&auth, &alias)?;
        assert!(bridge.read_login(uid).is_err());
        fs::remove_file(alias)?;
        let lock = bridge.0.join("auth.json.lock");
        symlink(&auth, &lock)?;
        assert!(bridge.read_login(uid).is_err());
        fs::remove_file(lock)?;
        let outside = home.path().join("elsewhere.json");
        fs::rename(&auth, &outside)?;
        symlink(&outside, &auth)?;
        assert!(bridge.read_login(uid).is_err());
        let host_link = home.path().join(".codex/auth.json");
        fs::remove_file(host_link)?;
        assert!(bridge.read_login(uid).is_err());
        Ok(())
    }
}
