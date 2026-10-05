use crate::config::ModelProfile;
use anyhow::{Context, Result, ensure};
use std::{
    fs::File,
    io::{BufReader, Read},
    path::{Path, PathBuf},
};

pub const DEFAULT_MODELS_DIR: &str = "/opt/valle/models";
const FILES: [&str; 3] = ["model.onnx", "tokenizer.json", "config.json"];

pub fn model_dir(root: &Path, profile: &ModelProfile) -> PathBuf {
    root.join(&profile.id).join(&profile.revision)
}

/// Hash the exact model assets in a fixed order. The digest is pinned by config.
pub fn model_digest(dir: &Path) -> Result<String> {
    let mut hash = blake3::Hasher::new();
    for name in FILES {
        let path = dir.join(name);
        let file = File::open(&path)
            .with_context(|| format!("missing model asset: {}", path.display()))?;
        let metadata = file.metadata()?;
        ensure!(
            metadata.is_file() && metadata.len() > 0 && metadata.len() <= 2 * 1024 * 1024 * 1024,
            "model asset is empty or too large: {name}"
        );
        hash.update(&(name.len() as u64).to_le_bytes());
        hash.update(name.as_bytes());
        hash.update(&metadata.len().to_le_bytes());
        let mut reader = BufReader::new(file);
        let mut buf = [0u8; 65536];
        loop {
            let n = reader.read(&mut buf)?;
            if n == 0 {
                break;
            }
            hash.update(&buf[..n]);
        }
    }
    Ok(hash.finalize().to_hex().to_string())
}

pub fn verify_model(root: &Path, profile: &ModelProfile) -> Result<PathBuf> {
    let dir = model_dir(root, profile);
    let actual = model_digest(&dir)?;
    ensure!(
        actual == profile.digest_blake3,
        "model asset digest differs from configured digest"
    );
    Ok(dir)
}
