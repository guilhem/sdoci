use crate::*;
use sha2::{Digest, Sha256};
use std::process::Command;

#[derive(Deserialize)]
pub(crate) struct ImageProcess {
    pub args: Vec<String>,
    pub env: Vec<String>,
    pub cwd: String,
    pub user: ImageUser,
}
#[derive(Deserialize)]
pub(crate) struct ImageUser {
    pub uid: u32,
    pub gid: u32,
    #[serde(rename = "additionalGids", default)]
    pub groups: Vec<u32>,
}

impl Runtime {
    pub(crate) fn image_dir(&self, id: &str) -> Result<PathBuf> {
        let digest = id.strip_prefix("sha256:").unwrap_or(id);
        ensure!(
            digest.len() == 64 && digest.bytes().all(|c| c.is_ascii_hexdigit()),
            "invalid image digest"
        );
        Ok(self.config.state_dir.join("images").join(digest))
    }

    pub(crate) fn image_process(&self, id: &str) -> Result<ImageProcess> {
        #[derive(Deserialize)]
        struct Bundle {
            process: ImageProcess,
        }
        let path = self.image_dir(id)?.join("bundle/config.json");
        Ok(read::<Bundle>(&path)?
            .context("image was not prepared")?
            .process)
    }

    pub(crate) fn image_entrypoint(&self, id: &str) -> Result<Vec<String>> {
        Ok(read(&self.image_dir(id)?.join("entrypoint.json"))?.unwrap_or_default())
    }

    pub fn pull(&self, reference: &str, auth: Option<&Auth>) -> Result<Image> {
        let reference = normalize(reference)?;
        let scratch = tempfile::tempdir_in(self.config.state_dir.join("images"))?;
        let layout = scratch.path().join("layout");
        let credentials = tempfile::tempdir_in(&self.config.run_dir)?;
        let auth_file = credentials.path().join("auth.json");
        let mut command = Command::new("skopeo");
        command.args(["copy", "--retry-times", "2"]);
        match auth {
            Some(auth) => {
                // Keep registry credentials out of argv and logs.
                let registry = reference.split('/').next().context("registry required")?;
                let mut encoder = Command::new("base64")
                    .arg("-w0")
                    .stdin(std::process::Stdio::piped())
                    .stdout(std::process::Stdio::piped())
                    .spawn()?;
                use std::io::Write;
                encoder
                    .stdin
                    .take()
                    .context("base64 stdin")?
                    .write_all(format!("{}:{}", auth.username, auth.password).as_bytes())?;
                let encoded = encoder.wait_with_output()?;
                ensure!(encoded.status.success(), "encode registry credentials");
                let details = serde_json::json!({"auth": String::from_utf8(encoded.stdout)?});
                let mut registries = serde_json::Map::new();
                registries.insert(registry.to_owned(), details.clone());
                if registry == "docker.io" {
                    registries.insert("registry-1.docker.io".into(), details);
                }
                write(&auth_file, &serde_json::json!({"auths": registries}))?;
            }
            None => write(&auth_file, &serde_json::json!({ "auths": {} }))?,
        }
        let manifest_digest_file = scratch.path().join("digest");
        run(command
            .arg("--src-authfile")
            .arg(&auth_file)
            .arg("--digestfile")
            .arg(&manifest_digest_file)
            .arg(format!("docker://{reference}"))
            .arg(format!("oci:{}:image", layout.display())))?;
        fs::remove_file(&auth_file)?;
        let expected = fs::read_to_string(manifest_digest_file)?.trim().to_owned();
        let index: serde_json::Value =
            read(&layout.join("index.json"))?.context("missing OCI index")?;
        let id = index["manifests"][0]["digest"]
            .as_str()
            .context("missing OCI descriptor digest")?
            .to_owned();
        ensure!(expected == id, "unexpected converted manifest digest");
        let converted = self.image_dir(&id)?;
        let bundle = scratch.path().join("bundle");
        let _lock = self.lock()?;
        let mut image = read::<Image>(&converted.join("record.json"))?.unwrap_or(Image {
            id: id.clone(),
            tags: vec![],
            digests: vec![],
            size: 0,
            uid: None,
        });
        if !converted.exists() {
            run(Command::new("umoci")
                .args(["unpack", "--image"])
                .arg(format!("{}:image", layout.display()))
                .arg(&bundle))?;
            #[derive(Deserialize)]
            struct Bundle {
                process: ImageProcess,
            }
            image.uid = Some(
                read::<Bundle>(&bundle.join("config.json"))?
                    .context("missing unpacked image config")?
                    .process
                    .user
                    .uid,
            );
            image.size = fs::read_dir(layout.join("blobs/sha256"))?
                .try_fold(0, |sum, e| Ok::<_, io::Error>(sum + e?.metadata()?.len()))?;
            let directory = scratch.path().join("ready");
            fs::create_dir(&directory)?;
            let descriptor: serde_json::Value =
                read(&layout.join("blobs/sha256").join(&id[7..]))?.context("missing manifest")?;
            let config_digest = descriptor["config"]["digest"]
                .as_str()
                .context("missing image configuration digest")?;
            let _ = self.image_dir(config_digest)?;
            let config: serde_json::Value =
                read(&layout.join("blobs/sha256").join(&config_digest[7..]))?
                    .context("missing image configuration")?;
            let entrypoint: Vec<String> =
                serde_json::from_value(config["config"]["Entrypoint"].clone()).or_else(|e| {
                    if config["config"]["Entrypoint"].is_null() {
                        Ok(Vec::new())
                    } else {
                        Err(e)
                    }
                })?;
            write(&directory.join("entrypoint.json"), &entrypoint)?;
            fs::rename(&bundle, directory.join("bundle"))?;
            write(&directory.join("record.json"), &image)?;
            fs::rename(directory, &converted)?;
            File::open(converted.parent().context("image cache parent")?)?.sync_all()?;
        }
        let references = if reference.contains('@') {
            &mut image.digests
        } else {
            &mut image.tags
        };
        if !references.contains(&reference) {
            references.push(reference.clone());
            write(&converted.join("record.json"), &image)?;
        }
        for mut other in self.images()? {
            if other.id != id && other.tags.contains(&reference) {
                other.tags.retain(|tag| tag != &reference);
                write(&self.image_dir(&other.id)?.join("record.json"), &other)?;
            }
        }
        Ok(image)
    }

    pub fn images(&self) -> Result<Vec<Image>> {
        self.records("images")
    }

    pub fn image_status(&self, reference: &str) -> Result<Option<Image>> {
        if reference.starts_with("sha256:") {
            return read(&self.image_dir(reference)?.join("record.json"));
        }
        let reference = normalize(reference)?;
        Ok(self
            .images()?
            .into_iter()
            .find(|image| image.tags.contains(&reference) || image.digests.contains(&reference)))
    }

    pub fn remove_image(&self, reference: &str) -> Result<()> {
        let _lock = self.lock()?;
        if let Some(image) = self.image_status(reference)? {
            let containers: Vec<Container> = self.records("containers")?;
            ensure!(
                !containers.iter().any(|c| c.image_ref == image.id),
                "image still in use"
            );
            remove_dir(&self.image_dir(&image.id)?)?;
        }
        Ok(())
    }
}

fn normalize(reference: &str) -> Result<String> {
    ensure!(
        !reference.is_empty()
            && reference.len() <= 512
            && !reference.contains("://")
            && reference
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b".:/_-@".contains(&c)),
        "invalid OCI image reference"
    );
    let (name, digest) = reference.split_once('@').unwrap_or((reference, ""));
    ensure!(
        !reference.contains('@')
            || (digest.starts_with("sha256:")
                && digest.len() == 71
                && digest[7..].bytes().all(|b| b.is_ascii_hexdigit())),
        "invalid image digest"
    );
    let (first, rest) = name.split_once('/').unwrap_or(("", name));
    let canonical = match first {
        "" => format!("docker.io/library/{rest}"),
        "index.docker.io" => format!("docker.io/{rest}"),
        host if host.contains(['.', ':']) || host == "localhost" => name.to_owned(),
        _ => format!("docker.io/{name}"),
    };
    let last = canonical.rsplit('/').next().unwrap_or_default();
    if !digest.is_empty() {
        Ok(format!("{canonical}@{digest}"))
    } else if last.contains(':') {
        Ok(canonical)
    } else {
        Ok(format!("{canonical}:latest"))
    }
}

pub(crate) fn stable_id(value: &str) -> String {
    format!("{:x}", Sha256::digest(value.as_bytes()))
}

#[cfg(test)]
mod test {
    #[test]
    fn references() {
        assert_eq!(
            super::normalize("busybox").unwrap(),
            "docker.io/library/busybox:latest"
        );
        assert_eq!(
            super::normalize("localhost:5000/fixture").unwrap(),
            "localhost:5000/fixture:latest"
        );
        assert!(super::normalize("busybox@sha256:foo").is_err());
        assert!(super::normalize("docker://busybox").is_err());
    }
}
