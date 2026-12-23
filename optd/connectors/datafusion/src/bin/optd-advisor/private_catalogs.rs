//! The operator selects one immutable export at startup, never the HTTP client.
use std::{fs::File, io::Read, path::Path};

use optd_datafusion::postgres_import::{ValidatedImport, validate_bundle};
use sha2::{Digest, Sha256};

pub const MAX_BYTES: usize = 32 * 1024 * 1024;
pub const ID: &str = "private";

pub struct PrivateCatalog {
    pub version: String,
    pub format_version: u32,
    pub sha256: String,
    pub bytes: Vec<u8>,
}

impl PrivateCatalog {
    pub fn load(path: &Path, version: String) -> Result<Self, &'static str> {
        if version.is_empty()
            || version.len() > 128
            || version
                .chars()
                .any(|c| !c.is_ascii_alphanumeric() && !"._-".contains(c))
        {
            return Err(
                "use a public catalog version of 1–128 letters, digits, dots, underscores or hyphens",
            );
        }
        let mut bytes = Vec::new();
        File::open(path)
            .and_then(|file| file.take((MAX_BYTES + 1) as u64).read_to_end(&mut bytes))
            .map_err(|_| "cannot read private catalog")?;
        if bytes.len() > MAX_BYTES {
            return Err("private catalog exceeds 32 MiB");
        }
        let import = import(&bytes, version.clone())?;
        Ok(Self {
            version,
            format_version: import.bundle().format_version,
            sha256: format!("{:x}", Sha256::digest(&bytes)),
            bytes,
        })
    }

    pub fn physical(&self) -> bool {
        self.format_version == 2
    }
}

pub fn import(bytes: &[u8], version: String) -> Result<ValidatedImport, &'static str> {
    let bundle = serde_json::from_slice(bytes).map_err(|_| "invalid private catalog JSON")?;
    validate_bundle(bundle, version).map_err(|_| "invalid private catalog")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_invalid_public_labels_before_reading_the_catalog() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("missing.json");
        for version in ["", "private/label", &"x".repeat(129)] {
            let error = PrivateCatalog::load(&missing, version.into())
                .err()
                .unwrap();
            assert!(error.starts_with("use a public catalog version"));
        }
        assert_eq!(
            PrivateCatalog::load(&missing, "v1".into()).err(),
            Some("cannot read private catalog")
        );
    }

    #[test]
    fn startup_distinguishes_oversized_malformed_and_invalid_exports() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let load_error = || PrivateCatalog::load(file.path(), "v1".into()).err();
        file.as_file().set_len(MAX_BYTES as u64 + 1).unwrap();
        assert_eq!(load_error(), Some("private catalog exceeds 32 MiB"));
        std::fs::write(file.path(), "not JSON").unwrap();
        assert_eq!(load_error(), Some("invalid private catalog JSON"));
        let mut bundle: serde_json::Value =
            serde_json::from_str(include_str!("../../../tests/advisor_http/pg19.json")).unwrap();
        bundle["relations"] = serde_json::json!([]);
        std::fs::write(file.path(), bundle.to_string()).unwrap();
        assert_eq!(load_error(), Some("invalid private catalog"));
    }
}
