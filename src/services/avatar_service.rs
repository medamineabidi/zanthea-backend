use crate::config::{avatar_dir, avatar_path};
use anyhow::Context;
use image::GenericImageView;
use image::imageops::FilterType;
use std::io::Cursor;

const MAX_FILE_SIZE: usize = 5 * 1024 * 1024; // 5 MB
const MAX_DIMENSION: u32 = 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AvatarFormat {
    Png,
    Jpeg,
    Webp,
}

impl AvatarFormat {
    fn from_bytes(data: &[u8]) -> Option<Self> {
        let format = image::guess_format(data).ok()?;
        match format {
            image::ImageFormat::Png => Some(AvatarFormat::Png),
            image::ImageFormat::Jpeg => Some(AvatarFormat::Jpeg),
            image::ImageFormat::WebP => Some(AvatarFormat::Webp),
            _ => None,
        }
    }
}

pub struct AvatarService {
    avatar_dir: std::path::PathBuf,
    avatar_path: std::path::PathBuf,
}

impl AvatarService {
    pub fn new() -> Self {
        Self {
            avatar_dir: avatar_dir(),
            avatar_path: avatar_path(),
        }
    }

    pub fn get_avatar_path(&self) -> &std::path::Path {
        &self.avatar_path
    }

    pub fn is_avatar_exists(&self) -> bool {
        self.avatar_path.exists()
    }

    pub async fn save_avatar(&self, raw_data: &[u8]) -> anyhow::Result<String> {
        eprintln!("[avatar] upload received ({} bytes)", raw_data.len());

        if raw_data.len() > MAX_FILE_SIZE {
            anyhow::bail!("avatar file exceeds maximum size of 5MB");
        }

        let format = AvatarFormat::from_bytes(raw_data)
            .ok_or_else(|| anyhow::anyhow!("unsupported image format; accepted: PNG, JPG, WEBP"))?;

        let data = raw_data.to_vec();
        let processed = tokio::task::spawn_blocking(move || Self::process_avatar(&data))
            .await
            .context("Failed to process avatar image")??;

        std::fs::create_dir_all(&self.avatar_dir).context("Failed to create avatar directory")?;

        let tmp_path = self.avatar_dir.join("profile.tmp.webp");
        tokio::fs::write(&tmp_path, &processed)
            .await
            .context("Failed to write temp avatar file")?;

        eprintln!("[avatar] processing complete, writing temp file");

        let final_path = self.avatar_path.clone();
        let final_path_for_check = final_path.clone();
        let tmp_path_owned = tmp_path.clone();
        tokio::task::spawn_blocking(move || {
            if final_path.exists() {
                std::fs::remove_file(&final_path).ok();
            }
            std::fs::rename(&tmp_path_owned, &final_path)
        })
        .await
        .context("Failed to rename avatar file")??;

        let exists = final_path_for_check.exists();
        eprintln!("[avatar] saved path: avatar/profile.webp");
        eprintln!("[avatar] exists: {}", exists);

        if !exists {
            anyhow::bail!("avatar file was not written successfully");
        }

        Ok("avatar/profile.webp".to_string())
    }

    pub async fn remove_avatar(&self) -> anyhow::Result<()> {
        if self.avatar_path.exists() {
            std::fs::remove_file(&self.avatar_path).context("Failed to remove avatar file")?;
        }
        Ok(())
    }

    fn process_avatar(raw_data: &[u8]) -> anyhow::Result<Vec<u8>> {
        let cursor = Cursor::new(raw_data);
        let format = image::guess_format(raw_data)
            .map_err(|e| anyhow::anyhow!("could not detect image format: {e}"))?;

        let img = image::load(cursor, format).context("Failed to load image")?;

        let (width, height) = img.dimensions();
        let square = width.min(height);

        let x = (width - square) / 2;
        let y = (height - square) / 2;

        let cropped = img.crop_imm(x, y, square, square);

        let final_size = if square > MAX_DIMENSION {
            MAX_DIMENSION
        } else {
            square
        };

        let resized = if final_size != square {
            cropped.resize(final_size, final_size, FilterType::Lanczos3)
        } else {
            cropped
        };

        let mut output = Vec::new();
        resized
            .write_to(&mut Cursor::new(&mut output), image::ImageFormat::WebP)
            .context("Failed to encode WebP")?;

        Ok(output)
    }
}

impl Default for AvatarService {
    fn default() -> Self {
        Self::new()
    }
}
