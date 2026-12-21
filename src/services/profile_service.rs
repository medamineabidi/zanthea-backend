use crate::config::{avatar_path, profile_path};
use anyhow::Context;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tokio::sync::Mutex;

const PROFILE_VERSION: i32 = 1;

pub const DEFAULT_WATCHLIST_NAME: &str = "Default Watchlist";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Profile {
    pub username: String,
    pub avatar: Option<String>,
    pub created_at: String,
    pub version: i32,
}

impl Default for Profile {
    fn default() -> Self {
        Self {
            username: String::new(),
            avatar: None,
            created_at: chrono::Utc::now().to_rfc3339(),
            version: PROFILE_VERSION,
        }
    }
}

impl Profile {
    fn migrate(self) -> Self {
        let mut profile = self;
        if profile.version < PROFILE_VERSION {
            eprintln!(
                "[profile] migrating from v{} to v{}",
                profile.version, PROFILE_VERSION
            );
            profile.version = PROFILE_VERSION;
        }
        profile
    }
}

pub struct ProfileService {
    profile_path: std::path::PathBuf,
}

impl ProfileService {
    pub fn new() -> Self {
        Self {
            profile_path: profile_path(),
        }
    }

    pub fn get_profile_path(&self) -> &std::path::Path {
        &self.profile_path
    }

    pub async fn load_or_default(&self) -> Profile {
        match self.load().await {
            Ok(profile) => profile,
            Err(e) => {
                eprintln!("[profile] load failed, using default: {e:#}");
                let mut default = Profile::default();
                default.username = "User".to_string();
                default
            }
        }
    }

    pub async fn load(&self) -> anyhow::Result<Profile> {
        let path = &self.profile_path;
        if !path.exists() {
            anyhow::bail!("profile.json not found");
        }

        let content = tokio::fs::read_to_string(path)
            .await
            .context("Failed to read profile.json")?;

        let mut profile: Profile =
            serde_json::from_str(&content).context("Failed to parse profile.json")?;

        profile = profile.migrate();

        if let Some(avatar) = &profile.avatar {
            let avatar_fs_path = resolve_avatar_path(avatar);
            if !avatar_fs_path.exists() {
                eprintln!("[profile] stale avatar reference detected: {}", avatar);
                profile.avatar = None;
                let _ = self.save(&profile).await;
                eprintln!("[profile] cleaned up stale avatar reference");
            }
        }

        Ok(profile)
    }

    pub async fn save(&self, profile: &Profile) -> anyhow::Result<()> {
        let path = &self.profile_path;
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).context("Failed to create profile directory")?;
        }

        let json = serde_json::to_string_pretty(profile).context("Failed to serialize profile")?;

        tokio::fs::write(path, json)
            .await
            .context("Failed to write profile.json")?;

        Ok(())
    }

    pub async fn create(&self, username: &str) -> anyhow::Result<Profile> {
        let username = username.trim();
        if username.is_empty() {
            anyhow::bail!("username cannot be empty");
        }

        if self.profile_path.exists() {
            anyhow::bail!("profile already exists");
        }

        let profile = Profile {
            username: username.to_string(),
            avatar: None,
            created_at: chrono::Utc::now().to_rfc3339(),
            version: PROFILE_VERSION,
        };

        self.save(&profile).await?;
        Ok(profile)
    }

    pub async fn get(&self) -> anyhow::Result<Profile> {
        self.load().await
    }

    pub async fn update_username(&self, username: &str) -> anyhow::Result<Profile> {
        let username = username.trim();
        if username.is_empty() {
            anyhow::bail!("username cannot be empty");
        }

        let mut profile = self.load().await?;
        profile.username = username.to_string();
        self.save(&profile).await?;
        Ok(profile)
    }

    pub async fn update_avatar(&self, avatar_path: &str) -> anyhow::Result<Profile> {
        let mut profile = self.load().await?;
        profile.avatar = Some(avatar_path.to_string());
        self.save(&profile).await?;
        Ok(profile)
    }

    pub async fn remove_avatar(&self) -> anyhow::Result<Profile> {
        let mut profile = self.load().await?;
        profile.avatar = None;
        self.save(&profile).await?;
        Ok(profile)
    }
}

impl Default for ProfileService {
    fn default() -> Self {
        Self::new()
    }
}

pub type SharedProfileService = Arc<Mutex<ProfileService>>;

pub fn shared() -> SharedProfileService {
    Arc::new(Mutex::new(ProfileService::new()))
}

fn resolve_avatar_path(avatar: &str) -> std::path::PathBuf {
    if avatar == "avatar/profile.webp" {
        return avatar_path();
    }
    std::path::PathBuf::from(avatar)
}
