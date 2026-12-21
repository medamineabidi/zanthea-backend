use anyhow::Context;
use std::env;

#[derive(Clone)]
pub struct MarketConfig {
    pub finnhub_api_key: String,
    pub twelve_data_api_key: String,
    pub massive_api_key: String,
    pub coingecko_api_key: Option<String>,
    pub coincap_api_key: Option<String>,
    pub eodhd_api_key: Option<String>,
    pub logo_dev_api_key: Option<String>,
    pub database_url: String,
}

fn default_local_db_path() -> std::path::PathBuf {
    let mut path = dirs::data_dir().unwrap_or_else(|| std::path::PathBuf::from("."));
    path.push("com.zanthea.app");
    path.push("zanthea.db");
    path
}

pub fn default_local_db_url() -> String {
    format!("sqlite:{}", default_local_db_path().to_string_lossy().replace('\\', "/"))
}

pub fn parse_db_url(url: &str) -> (std::path::PathBuf, String) {
    let mut sqlite_path = url
        .strip_prefix("sqlite://")
        .or_else(|| url.strip_prefix("sqlite:"))
        .unwrap_or(url);

    if sqlite_path.starts_with('/') && sqlite_path.len() > 2 {
        if let Some(ch) = sqlite_path.chars().nth(1) {
            if ch.is_alphabetic() && sqlite_path.chars().nth(2) == Some(':') {
                sqlite_path = &sqlite_path[1..];
            }
        }
    }

    let sqlite_path = sqlite_path.replace('/', std::path::MAIN_SEPARATOR_STR);
    let path = std::path::PathBuf::from(&sqlite_path);
    let normalized = format!("sqlite://{}", sqlite_path.replace('\\', "/"));
    (path, normalized)
}

/// Returns the OS application data directory for Zanthea.
pub fn app_data_dir() -> std::path::PathBuf {
    let mut path = dirs::data_dir().unwrap_or_else(|| std::path::PathBuf::from("."));
    path.push("com.zanthea.app");
    path
}

/// Returns the active profile subdirectory name, if PROFILE_DIR is set.
fn active_profile_subdir() -> Option<String> {
    std::env::var("PROFILE_DIR").ok().filter(|s| !s.trim().is_empty())
}

/// Returns the path to the local profile metadata file.
pub fn profile_path() -> std::path::PathBuf {
    let mut path = app_data_dir();
    if let Some(subdir) = active_profile_subdir() {
        path.push(subdir);
    }
    path.push("profile.json");
    path
}

/// Returns the path to the avatar directory.
pub fn avatar_dir() -> std::path::PathBuf {
    let mut path = app_data_dir();
    path.push("avatar");
    path
}

/// Returns the path to the processed avatar file.
pub fn avatar_path() -> std::path::PathBuf {
    let mut path = avatar_dir();
    path.push("profile.webp");
    path
}

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs;

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ProviderConfig {
    #[serde(default)]
    pub providers: HashMap<String, Option<String>>,
}

pub fn config_path() -> std::path::PathBuf {
    if let Ok(p) = std::env::var("ZANTHEA_CONFIG_PATH") {
        if !p.trim().is_empty() {
            return std::path::PathBuf::from(p);
        }
    }
    let mut path = app_data_dir();
    path.push("config.json");
    path
}

pub fn load_provider_config() -> ProviderConfig {
    let path = config_path();
    if !path.exists() {
        if let Some(parent) = path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        let default_cfg = ProviderConfig::default();
        if let Ok(json) = serde_json::to_string_pretty(&default_cfg) {
            let _ = std::fs::write(&path, json);
        }
        return default_cfg;
    }
    if let Ok(content) = std::fs::read_to_string(&path) {
        if let Ok(cfg) = serde_json::from_str::<ProviderConfig>(&content) {
            return cfg;
        }
    }
    ProviderConfig::default()
}

pub fn save_provider_config(cfg: &ProviderConfig) -> anyhow::Result<()> {
    let path = config_path();
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let json = serde_json::to_string_pretty(cfg)?;
    let tmp = path.with_extension("json.tmp");
    fs::write(&tmp, json)?;
    fs::rename(&tmp, &path)?;
    Ok(())
}

impl MarketConfig {
    pub fn from_sources() -> anyhow::Result<Self> {
        let cfg = load_provider_config();
        let get = |key: &str| -> Option<String> {
            cfg.providers.get(key).cloned().flatten().filter(|v| !v.trim().is_empty())
        };

        let finnhub_api_key = get("finnhub").unwrap_or_default();
        let twelve_data_api_key = get("twelve_data").unwrap_or_default();
        let massive_api_key = get("massive").unwrap_or_default();
        let coingecko_api_key = get("coingecko");
        let coincap_api_key = None;
        let eodhd_api_key = get("eodhd");
        let logo_dev_api_key = get("logo_dev");

        let database_url = env::var("DATABASE_URL").ok()
            .or_else(|| {
                #[cfg(debug_assertions)]
                { option_env!("ZANTHEA_DEV_DB_PATH").map(String::from) }
                #[cfg(not(debug_assertions))]
                { None }
            })
            .unwrap_or_else(|| default_local_db_path().to_string_lossy().to_string());
        let database_url = if database_url.starts_with("sqlite://") {
            database_url
        } else if database_url.starts_with("sqlite:") {
            format!("sqlite://{}", database_url.strip_prefix("sqlite:").unwrap().replace('\\', "/"))
        } else {
            format!("sqlite://{}", database_url.replace('\\', "/"))
        };

        Ok(Self {
            finnhub_api_key,
            twelve_data_api_key,
            massive_api_key,
            coingecko_api_key,
            coincap_api_key,
            eodhd_api_key,
            logo_dev_api_key,
            database_url,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::env;

    #[test]
    fn config_save_load_roundtrip() {
        let dir = std::env::temp_dir().join("zanthea_cfg_test");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("config.json");
        unsafe { env::set_var("ZANTHEA_CONFIG_PATH", path.to_str().unwrap()); }
        let mut cfg = ProviderConfig::default();
        cfg.providers.insert("coingecko".to_string(), Some("key123".to_string()));
        cfg.providers.insert("finnhub".to_string(), None);
        save_provider_config(&cfg).unwrap();
        let loaded = load_provider_config();
        assert_eq!(loaded.providers.get("coingecko").cloned().flatten(), Some("key123".to_string()));
        assert_eq!(loaded.providers.get("finnhub").cloned().flatten(), None);
        unsafe { env::remove_var("ZANTHEA_CONFIG_PATH"); }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn avatar_paths_ignore_profile_dir() {
        let original = std::env::var("PROFILE_DIR").ok();
        unsafe { std::env::remove_var("PROFILE_DIR"); }
        let base = app_data_dir();
        assert_eq!(avatar_dir(), base.join("avatar"));
        assert_eq!(avatar_path(), base.join("avatar").join("profile.webp"));

        unsafe { std::env::set_var("PROFILE_DIR", "Myself"); }
        assert_eq!(avatar_dir(), base.join("avatar"));
        assert_eq!(avatar_path(), base.join("avatar").join("profile.webp"));

        match original {
            Some(v) => unsafe { std::env::set_var("PROFILE_DIR", v); },
            None => unsafe { std::env::remove_var("PROFILE_DIR"); },
        }
    }

    #[test]
    fn load_provider_config_creates_missing_file() {
        let dir = std::env::temp_dir().join("zanthea_cfg_create_test");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("config.json");
        unsafe { env::set_var("ZANTHEA_CONFIG_PATH", path.to_str().unwrap()); }
        assert!(!path.exists());
        let cfg = load_provider_config();
        assert!(path.exists());
        let content = std::fs::read_to_string(&path).unwrap();
        let parsed: ProviderConfig = serde_json::from_str(&content).unwrap();
        assert_eq!(parsed.providers, cfg.providers);
        unsafe { env::remove_var("ZANTHEA_CONFIG_PATH"); }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn config_persistence_updates_saved_value() {
        let dir = std::env::temp_dir().join("zanthea_cfg_persist_test");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("config.json");
        unsafe { env::set_var("ZANTHEA_CONFIG_PATH", path.to_str().unwrap()); }
        let mut cfg = ProviderConfig::default();
        cfg.providers.insert("coingecko".to_string(), Some("OLD".to_string()));
        cfg.providers.insert("finnhub".to_string(), Some("FH".to_string()));
        save_provider_config(&cfg).unwrap();

        let mut cfg2 = load_provider_config();
        cfg2.providers.insert("coingecko".to_string(), Some("NEW".to_string()));
        save_provider_config(&cfg2).unwrap();

        let content = std::fs::read_to_string(&path).unwrap();
        let parsed: ProviderConfig = serde_json::from_str(&content).unwrap();
        assert_eq!(parsed.providers.get("coingecko").cloned().flatten(), Some("NEW".to_string()));
        assert_eq!(parsed.providers.get("finnhub").cloned().flatten(), Some("FH".to_string()));

        unsafe { env::remove_var("ZANTHEA_CONFIG_PATH"); }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn config_persistence_clears_saved_value() {
        let dir = std::env::temp_dir().join("zanthea_cfg_clear_test");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("config.json");
        unsafe { env::set_var("ZANTHEA_CONFIG_PATH", path.to_str().unwrap()); }
        let mut cfg = ProviderConfig::default();
        cfg.providers.insert("coingecko".to_string(), Some("OLD".to_string()));
        save_provider_config(&cfg).unwrap();

        let mut cfg2 = load_provider_config();
        cfg2.providers.insert("coingecko".to_string(), None);
        save_provider_config(&cfg2).unwrap();

        let content = std::fs::read_to_string(&path).unwrap();
        let parsed: ProviderConfig = serde_json::from_str(&content).unwrap();
        assert_eq!(parsed.providers.get("coingecko").cloned().flatten(), None);

        unsafe { env::remove_var("ZANTHEA_CONFIG_PATH"); }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn partial_update_preserves_others() {
        let dir = std::env::temp_dir().join("zanthea_cfg_test2");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("config.json");
        unsafe { env::set_var("ZANTHEA_CONFIG_PATH", path.to_str().unwrap()); }
        let mut cfg = ProviderConfig::default();
        cfg.providers.insert("coingecko".to_string(), Some("cg".to_string()));
        cfg.providers.insert("finnhub".to_string(), Some("fh".to_string()));
        save_provider_config(&cfg).unwrap();
        // partial update: only update coingecko
        let mut cfg2 = load_provider_config();
        cfg2.providers.insert("coingecko".to_string(), Some("cg2".to_string()));
        save_provider_config(&cfg2).unwrap();
        let loaded = load_provider_config();
        assert_eq!(loaded.providers.get("coingecko").cloned().flatten(), Some("cg2".to_string()));
        assert_eq!(loaded.providers.get("finnhub").cloned().flatten(), Some("fh".to_string()));
        unsafe { env::remove_var("ZANTHEA_CONFIG_PATH"); }
        let _ = std::fs::remove_dir_all(&dir);
    }
}
