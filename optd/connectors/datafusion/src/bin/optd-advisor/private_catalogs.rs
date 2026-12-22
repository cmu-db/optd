//! The operator selects one immutable export at startup, never the HTTP client.
use std::{fs::File, io::Read, path::Path};

use optd_datafusion::postgres_import::{ValidatedImport, validate_bundle};

pub const MAX_BYTES: usize = 32 * 1024 * 1024;
pub const ID: &str = "private";

pub struct PrivateCatalog {
    pub version: String,
    pub physical: bool,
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
            physical: import.bundle().format_version == 2,
            bytes,
        })
    }
}

pub fn import(bytes: &[u8], version: String) -> Result<ValidatedImport, &'static str> {
    let bundle = serde_json::from_slice(bytes).map_err(|_| "invalid private catalog JSON")?;
    validate_bundle(bundle, version).map_err(|_| "invalid private catalog")
}
