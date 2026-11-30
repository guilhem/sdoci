use crate::*;
use base64::{Engine, engine::general_purpose::STANDARD};
use oci_spec::{
    distribution::Reference,
    image::{
        Digest as OciDigest, DigestAlgorithm, ImageConfiguration, ImageIndex, ImageManifest,
        Sha256Digest,
    },
    runtime::{Process, Spec},
};
use sha2::{Digest, Sha256};
use std::process::Command;

pub(crate) fn bundle_process(bundle: &Path) -> Result<Process> {
    Spec::load(bundle.join("config.json"))?
        .process_mut()
        .take()
        .context("unpacked OCI bundle has no process")
}

fn image_entrypoint(layout: &Path, manifest_digest: &OciDigest) -> Result<Vec<String>> {
    let blob = |digest: &OciDigest| -> Result<PathBuf> {
        ensure!(
            digest.algorithm() == &DigestAlgorithm::Sha256,
            "expected a SHA-256 image blob"
        );
        Ok(layout.join("blobs/sha256").join(digest.digest()))
    };
    let manifest = ImageManifest::from_file(blob(manifest_digest)?)?;
    let config = ImageConfiguration::from_file(blob(manifest.config().digest())?)?;
    Ok(config
        .config()
        .as_ref()
        .and_then(|config| config.entrypoint().clone())
        .unwrap_or_default())
}

impl Runtime {
    pub(crate) fn image_dir(&self, id: &str) -> Result<PathBuf> {
        let digest: Sha256Digest = id.strip_prefix("sha256:").unwrap_or(id).parse()?;
        Ok(self.config.state_dir.join("images").join(digest.digest()))
    }

    pub(crate) fn image_entrypoint(&self, id: &str) -> Result<Vec<String>> {
        Ok(read(&self.image_dir(id)?.join("entrypoint.json"))?.unwrap_or_default())
    }

    pub fn pull(&self, reference: &str, auth: Option<&Auth>) -> Result<Image> {
        let reference = parse_reference(reference)?;
        let scratch = tempfile::tempdir_in(self.config.state_dir.join("images"))?;
        let layout = scratch.path().join("layout");
        let credentials = tempfile::tempdir_in(&self.config.run_dir)?;
        let auth_file = credentials.path().join("auth.json");
        let mut command = Command::new("skopeo");
        command.args(["copy", "--retry-times", "2"]);
        match auth {
            Some(auth) => {
                // Keep registry credentials out of argv and logs.
                let registry = reference.registry();
                let encoded = STANDARD.encode(format!("{}:{}", auth.username, auth.password));
                let details = serde_json::json!({"auth": encoded});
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
        let index = ImageIndex::from_file(layout.join("index.json"))?;
        let manifest_digest = index
            .manifests()
            .first()
            .context("empty OCI index")?
            .digest();
        let id = manifest_digest.to_string();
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
            image.uid = Some(bundle_process(&bundle)?.user().uid());
            image.size = fs::read_dir(layout.join("blobs/sha256"))?
                .try_fold(0, |sum, e| Ok::<_, io::Error>(sum + e?.metadata()?.len()))?;
            let directory = scratch.path().join("ready");
            fs::create_dir(&directory)?;
            let entrypoint = image_entrypoint(&layout, manifest_digest)?;
            write(&directory.join("entrypoint.json"), &entrypoint)?;
            fs::rename(&bundle, directory.join("bundle"))?;
            write(&directory.join("record.json"), &image)?;
            fs::rename(directory, &converted)?;
            File::open(converted.parent().context("image cache parent")?)?.sync_all()?;
        }
        let references = if reference.digest().is_some() {
            &mut image.digests
        } else {
            &mut image.tags
        };
        let reference = reference.whole();
        if !references
            .iter()
            .any(|name| same_reference(name, &reference))
        {
            references.push(reference.clone());
            write(&converted.join("record.json"), &image)?;
        }
        for mut other in self.images()? {
            if other.id != id && other.tags.iter().any(|tag| same_reference(tag, &reference)) {
                other.tags.retain(|tag| !same_reference(tag, &reference));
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
        let reference = parse_reference(reference)?.whole();
        Ok(find_image(self.images()?, &reference))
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

fn parse_reference(input: &str) -> Result<Reference> {
    ensure!(input.len() <= 512, "image reference too long");
    let reference: Reference = input.parse()?;
    if let Some(digest) = reference.digest() {
        let digest: OciDigest = digest.parse()?;
        ensure!(
            digest.algorithm() == &DigestAlgorithm::Sha256,
            "only SHA-256 image digests are supported"
        );
    }
    Ok(reference)
}

fn same_reference(stored: &str, canonical: &str) -> bool {
    // Earlier records omitted "library/" for explicitly qualified Docker Hub images.
    stored == canonical
        || canonical
            .strip_prefix("docker.io/library/")
            .is_some_and(|tail| {
                !tail.contains('/') && stored.strip_prefix("docker.io/") == Some(tail)
            })
}

fn find_image(images: Vec<Image>, reference: &str) -> Option<Image> {
    let mut alias = None;
    for image in images {
        let mut names = image.tags.iter().chain(&image.digests);
        if names.clone().any(|name| name == reference) {
            return Some(image);
        }
        if alias.is_none() && names.any(|name| same_reference(name, reference)) {
            alias = Some(image);
        }
    }
    alias
}

pub(crate) fn stable_id(value: &str) -> String {
    format!("{:x}", Sha256::digest(value.as_bytes()))
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn references() -> Result<()> {
        for input in ["busybox", "docker.io/busybox", "index.docker.io/busybox"] {
            assert_eq!(
                parse_reference(input)?.whole(),
                "docker.io/library/busybox:latest"
            );
        }
        let digest = format!("sha256:{}", "ab".repeat(32));
        let name = format!("localhost:5000/fixture:tag@{digest}");
        let reference = parse_reference(&name)?;
        assert_eq!(reference.whole(), name);
        assert_eq!(reference.registry(), "localhost:5000");
        assert_eq!(reference.digest(), Some(digest.as_str()));
        for invalid in [
            "busybox@sha256:foo",
            "docker://busybox",
            "localhost:5000/Foo",
            &format!("busybox@sha512:{}", "ab".repeat(64)),
        ] {
            assert!(parse_reference(invalid).is_err(), "{invalid}");
        }
        assert!(same_reference(
            "docker.io/busybox:latest",
            "docker.io/library/busybox:latest"
        ));
        assert!(!same_reference(
            "example.org/busybox:latest",
            "docker.io/library/busybox:latest"
        ));
        assert!(!same_reference(
            "docker.io/org/app:latest",
            "docker.io/library/org/app:latest"
        ));
        Ok(())
    }

    #[test]
    fn canonical_reference_wins_over_a_cached_alias() {
        let reference = "docker.io/library/busybox:latest";
        let alias = Image {
            id: "alias".into(),
            tags: vec!["docker.io/busybox:latest".into()],
            digests: vec![],
            size: 0,
            uid: None,
        };
        let canonical = Image {
            id: "canonical".into(),
            tags: vec![reference.into()],
            ..alias.clone()
        };
        assert_eq!(
            find_image(vec![alias.clone(), canonical], reference).unwrap().id,
            "canonical"
        );
        assert_eq!(find_image(vec![alias], reference).unwrap().id, "alias");
    }

    #[test]
    fn entrypoint_uses_sha256_blobs_and_preserves_absent_defaults() -> Result<()> {
        let layout = tempfile::tempdir()?;
        let blobs = layout.path().join("blobs/sha256");
        let manifest_digest: OciDigest = format!("sha256:{}", "01".repeat(32)).parse()?;
        let config_digest: OciDigest = format!("sha256:{}", "02".repeat(32)).parse()?;
        let manifest = serde_json::json!({
            "schemaVersion": 2, "layers": [],
            "config": {"mediaType": "application/vnd.oci.image.config.v1+json", "digest": config_digest, "size": 100}
        });
        let image = serde_json::json!({
            "architecture": "amd64", "os": "linux", "rootfs": {"type": "layers", "diff_ids": []},
            "config": {"Entrypoint": ["/run"], "Cmd": ["--serve"]}
        });
        let manifest_path = blobs.join(manifest_digest.digest());
        let config_path = blobs.join(config_digest.digest());
        write(&manifest_path, &manifest)?;
        write(&config_path, &image)?;
        assert_eq!(image_entrypoint(layout.path(), &manifest_digest)?, ["/run"]);
        let mut image = image;
        image["config"]
            .as_object_mut()
            .unwrap()
            .remove("Entrypoint");
        write(&config_path, &image)?;
        assert!(image_entrypoint(layout.path(), &manifest_digest)?.is_empty());
        let mut manifest = manifest;
        for invalid in [
            format!("sha512:{}", "02".repeat(64)),
            "sha256:../config".into(),
        ] {
            manifest["config"]["digest"] = invalid.into();
            write(&manifest_path, &manifest)?;
            assert!(image_entrypoint(layout.path(), &manifest_digest).is_err());
        }
        Ok(())
    }

    #[test]
    fn unpacked_process_preserves_user_and_defaults() -> Result<()> {
        let bundle = tempfile::tempdir()?;
        write(
            &bundle.path().join("config.json"),
            &serde_json::json!({
                "ociVersion": "1.0.2",
                "process": {
                    "user": {"uid": 123, "gid": 456, "additionalGids": [12, 34]},
                    "args": ["/bin/app", "hello"], "env": ["HELLO=world"], "cwd": "/work"
                }
            }),
        )?;
        let process = bundle_process(bundle.path())?;
        assert_eq!(process.user().uid(), 123);
        assert_eq!(process.user().gid(), 456);
        assert_eq!(
            process.user().additional_gids().as_deref(),
            Some([12, 34].as_slice())
        );
        assert_eq!(process.args().as_ref().unwrap(), &["/bin/app", "hello"]);
        assert_eq!(process.env().as_ref().unwrap(), &["HELLO=world"]);
        assert_eq!(process.cwd(), Path::new("/work"));
        Ok(())
    }
}
