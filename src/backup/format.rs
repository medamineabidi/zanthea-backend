use aes_gcm::{
    Aes256Gcm, Key, Nonce,
    aead::{Aead, KeyInit},
};
use anyhow::{Context, Result, anyhow};
use argon2::{Algorithm, Argon2, Params, Version};
use rand::RngCore;
use serde::{Deserialize, Serialize};
use std::path::Path;
use tar::Builder;

const MAGIC: &[u8; 4] = b"ZBK1";
pub const FORMAT_VERSION: u32 = 1;
pub const SALT_LEN: usize = 32;
pub const NONCE_LEN: usize = 12;
pub const KDF_MEMORY_COST: u32 = 65536;
pub const KDF_ITERATIONS: u32 = 3;
pub const KDF_PARALLELISM: u32 = 1;
pub const KEY_LEN: usize = 32;

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct BackupManifest {
    pub format_version: u32,
    pub creation_timestamp: String,
    pub application: String,
    pub database_filename: String,
    pub profile_included: bool,
    pub avatar_included: bool,
    pub avatar_path: Option<String>,
}

#[derive(Debug)]
pub struct BackupHeader {
    pub format_version: u32,
    pub kdf: u8,
    pub kdf_memory_cost: u32,
    pub kdf_iterations: u32,
    pub kdf_parallelism: u32,
    pub salt: [u8; SALT_LEN],
    pub nonce: [u8; NONCE_LEN],
    pub payload_len: u32,
}

impl BackupHeader {
    pub const SERIALIZED_SIZE: usize =
        4 + 4 + 1 + 4 + 4 + 4 + SALT_LEN + NONCE_LEN + 4;

    pub fn serialize(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(Self::SERIALIZED_SIZE);
        buf.extend_from_slice(MAGIC);
        buf.extend_from_slice(&self.format_version.to_le_bytes());
        buf.push(self.kdf);
        buf.extend_from_slice(&self.kdf_memory_cost.to_le_bytes());
        buf.extend_from_slice(&self.kdf_iterations.to_le_bytes());
        buf.extend_from_slice(&self.kdf_parallelism.to_le_bytes());
        buf.extend_from_slice(&self.salt);
        buf.extend_from_slice(&self.nonce);
        buf.extend_from_slice(&self.payload_len.to_le_bytes());
        buf
    }

    pub fn deserialize(data: &[u8]) -> Result<Self, FormatError> {
        if data.len() < Self::SERIALIZED_SIZE {
            return Err(FormatError::TruncatedHeader(data.len()));
        }
        let mut offset = 0;

        let magic = &data[offset..offset + 4];
        if magic != MAGIC {
            return Err(FormatError::InvalidMagic(format!("{:02x?}", magic)));
        }
        offset += 4;

        let format_version =
            u32::from_le_bytes(data[offset..offset + 4].try_into().unwrap());
        offset += 4;

        let kdf = data[offset];
        offset += 1;

        let kdf_memory_cost =
            u32::from_le_bytes(data[offset..offset + 4].try_into().unwrap());
        offset += 4;

        let kdf_iterations =
            u32::from_le_bytes(data[offset..offset + 4].try_into().unwrap());
        offset += 4;

        let kdf_parallelism =
            u32::from_le_bytes(data[offset..offset + 4].try_into().unwrap());
        offset += 4;

        let salt: [u8; SALT_LEN] = data[offset..offset + SALT_LEN]
            .try_into()
            .map_err(|_| FormatError::InvalidLength("salt"))?;
        offset += SALT_LEN;

        let nonce: [u8; NONCE_LEN] = data[offset..offset + NONCE_LEN]
            .try_into()
            .map_err(|_| FormatError::InvalidLength("nonce"))?;
        offset += NONCE_LEN;

        let payload_len =
            u32::from_le_bytes(data[offset..offset + 4].try_into().unwrap());

        Ok(BackupHeader {
            format_version,
            kdf,
            kdf_memory_cost,
            kdf_iterations,
            kdf_parallelism,
            salt,
            nonce,
            payload_len,
        })
    }
}

#[derive(Debug)]
pub enum FormatError {
    InvalidMagic(String),
    UnsupportedVersion(u32),
    TruncatedHeader(usize),
    InvalidLength(&'static str),
    Corrupted(String),
}

impl std::fmt::Display for FormatError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            FormatError::InvalidMagic(m) => {
                write!(f, "invalid backup magic: {}", m)
            }
            FormatError::UnsupportedVersion(v) => {
                write!(f, "unsupported backup format version: {}", v)
            }
            FormatError::TruncatedHeader(n) => {
                write!(f, "header too short: {} bytes", n)
            }
            FormatError::InvalidLength(field) => {
                write!(f, "invalid length for field: {}", field)
            }
            FormatError::Corrupted(msg) => {
                write!(f, "corrupted backup: {}", msg)
            }
        }
    }
}

impl std::error::Error for FormatError {}

pub fn derive_backup_key(password: &str, salt: &[u8; SALT_LEN]) -> Result<[u8; KEY_LEN]> {
    eprintln!("[restore] derive_backup_key: salt len = {}", salt.len());
    let params = Params::new(KDF_MEMORY_COST, KDF_ITERATIONS, KDF_PARALLELISM, Some(KEY_LEN))
        .map_err(|e| anyhow!("invalid KDF params: {}", e))?;
    let argon2 = Argon2::new(Algorithm::Argon2id, Version::V0x13, params);

    let mut key = [0u8; KEY_LEN];
    argon2
        .hash_password_into(password.as_bytes(), salt, &mut key)
        .map_err(|e| anyhow!("key derivation failed: {}", e))?;

    Ok(key)
}

pub fn generate_salt() -> [u8; SALT_LEN] {
    let mut salt = [0u8; SALT_LEN];
    rand::thread_rng().fill_bytes(&mut salt);
    salt
}

pub fn generate_nonce() -> [u8; NONCE_LEN] {
    let mut nonce = [0u8; NONCE_LEN];
    rand::thread_rng().fill_bytes(&mut nonce);
    nonce
}

pub fn encrypt_payload(
    key: &[u8; KEY_LEN],
    nonce: &[u8; NONCE_LEN],
    plaintext: &[u8],
) -> Result<Vec<u8>> {
    let cipher = Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(key));
    let n = Nonce::from_slice(nonce);
    cipher
        .encrypt(n, plaintext)
        .map_err(|e| anyhow!("encryption failed: {}", e))
}

pub fn decrypt_payload(
    key: &[u8; KEY_LEN],
    nonce: &[u8; NONCE_LEN],
    ciphertext: &[u8],
) -> Result<Vec<u8>> {
    let cipher = Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(key));
    let n = Nonce::from_slice(nonce);
    cipher
        .decrypt(n, ciphertext)
        .map_err(|e| anyhow!("decryption failed: {}", e))
}

pub fn build_archive(
    db_bytes: &[u8],
    profile_bytes: Option<&[u8]>,
    avatar_bytes: Option<&[u8]>,
    config_bytes: Option<&[u8]>,
) -> Result<Vec<u8>> {
    let mut buf = std::io::Cursor::new(Vec::new());
    {
        let mut tar = Builder::new(&mut buf);
        let mut db_header = tar::Header::new_gnu();
        db_header.set_path("database/zanthea.db")?;
        db_header.set_size(db_bytes.len() as u64);
        db_header.set_mode(0o644);
        db_header.set_mtime(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs(),
        );
        db_header.set_cksum();
        tar.append(&db_header, &mut std::io::Cursor::new(db_bytes))?;

        if let Some(profile) = profile_bytes {
            let mut hdr = tar::Header::new_gnu();
            hdr.set_path("profile.json")?;
            hdr.set_size(profile.len() as u64);
            hdr.set_mode(0o644);
            hdr.set_mtime(
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs(),
            );
            hdr.set_cksum();
            tar.append(&hdr, &mut std::io::Cursor::new(profile))?;
        }

        if let Some(avatar) = avatar_bytes {
            let mut hdr = tar::Header::new_gnu();
            hdr.set_path("avatar/profile.webp")?;
            hdr.set_size(avatar.len() as u64);
            hdr.set_mode(0o644);
            hdr.set_mtime(
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs(),
            );
            hdr.set_cksum();
            tar.append(&hdr, &mut std::io::Cursor::new(avatar))?;
        }

        if let Some(config) = config_bytes {
            let mut hdr = tar::Header::new_gnu();
            hdr.set_path("config.json")?;
            hdr.set_size(config.len() as u64);
            hdr.set_mode(0o600);
            hdr.set_mtime(
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs(),
            );
            hdr.set_cksum();
            tar.append(&hdr, &mut std::io::Cursor::new(config))?;
        }

        tar.into_inner()?;
    }
    Ok(buf.into_inner())
}

pub fn parse_archive(archive: &[u8]) -> Result<ParsedArchive> {
    let cursor = std::io::Cursor::new(archive);
    let mut tar = tar::Archive::new(cursor);

    let mut database: Option<Vec<u8>> = None;
    let mut profile: Option<Vec<u8>> = None;
    let mut avatar: Option<Vec<u8>> = None;
    let mut config: Option<Vec<u8>> = None;

    for entry in tar.entries()? {
        let mut entry = entry.context("failed to read archive entry")?;
        let path = entry
            .path()
            .map_err(|e| anyhow!("invalid entry path: {}", e))?
            .to_string_lossy()
            .to_string();

        if path.is_empty() {
            return Err(anyhow!("invalid empty archive entry path"));
        }
        if std::path::Path::new(&path).is_absolute() {
            return Err(anyhow!("absolute archive entry path is not allowed: {}", path));
        }
        if path.split('/').any(|part| part == ".." || part == ".") {
            return Err(anyhow!("path traversal in archive entry is not allowed: {}", path));
        }

        let mut data = Vec::new();
        std::io::Read::read_to_end(&mut entry, &mut data)
            .context("failed to read archive entry data")?;

        match path.as_str() {
            "database/zanthea.db" => database = Some(data),
            "profile.json" => profile = Some(data),
            "avatar/profile.webp" => avatar = Some(data),
            "config.json" => config = Some(data),
            _ => {
                return Err(anyhow!("unexpected archive entry: {}", path));
            }
        }
    }

    Ok(ParsedArchive {
        database,
        profile,
        avatar,
        config,
    })
}

pub struct ParsedArchive {
    pub database: Option<Vec<u8>>,
    pub profile: Option<Vec<u8>>,
    pub avatar: Option<Vec<u8>>,
    pub config: Option<Vec<u8>>,
}

pub fn write_backup_file(
    path: &Path,
    header: &BackupHeader,
    encrypted_payload: &[u8],
) -> Result<()> {
    let mut file = std::fs::File::create(path)
        .with_context(|| format!("failed to create backup file: {}", path.display()))?;
    let header_bytes = header.serialize();
    std::io::Write::write_all(&mut file, &header_bytes)
        .context("failed to write header")?;
    std::io::Write::write_all(&mut file, encrypted_payload)
        .context("failed to write payload")?;
    Ok(())
}

pub fn read_backup_file(path: &Path) -> Result<(BackupHeader, Vec<u8>)> {
    let data = std::fs::read(path)
        .with_context(|| format!("failed to read backup file: {}", path.display()))?;
    if data.len() < BackupHeader::SERIALIZED_SIZE {
        return Err(anyhow!("backup file too small"));
    }
    let header = BackupHeader::deserialize(&data)
        .map_err(|e| anyhow!("{}", e))?;
    let payload = data[BackupHeader::SERIALIZED_SIZE..].to_vec();
    if payload.len() as u32 != header.payload_len {
        return Err(anyhow!(
            "payload length mismatch: header={}, actual={}",
            header.payload_len,
            payload.len()
        ));
    }
    Ok((header, payload))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_header_serialize_deserialize_roundtrip() {
        let header = BackupHeader {
            format_version: FORMAT_VERSION,
            kdf: 1,
            kdf_memory_cost: KDF_MEMORY_COST,
            kdf_iterations: KDF_ITERATIONS,
            kdf_parallelism: KDF_PARALLELISM,
            salt: generate_salt(),
            nonce: generate_nonce(),
            payload_len: 12345,
        };

        let serialized = header.serialize();
        let deserialized = BackupHeader::deserialize(&serialized).unwrap();

        assert_eq!(deserialized.format_version, header.format_version);
        assert_eq!(deserialized.kdf, header.kdf);
        assert_eq!(deserialized.kdf_memory_cost, header.kdf_memory_cost);
        assert_eq!(deserialized.kdf_iterations, header.kdf_iterations);
        assert_eq!(deserialized.kdf_parallelism, header.kdf_parallelism);
        assert_eq!(deserialized.salt, header.salt);
        assert_eq!(deserialized.nonce, header.nonce);
        assert_eq!(deserialized.payload_len, header.payload_len);
    }

    #[test]
    fn test_header_serialized_size() {
        let header = BackupHeader {
            format_version: 0,
            kdf: 0,
            kdf_memory_cost: 0,
            kdf_iterations: 0,
            kdf_parallelism: 0,
            salt: [0u8; SALT_LEN],
            nonce: [0u8; NONCE_LEN],
            payload_len: 0,
        };
        let serialized = header.serialize();
        assert_eq!(serialized.len(), BackupHeader::SERIALIZED_SIZE);
    }

    #[test]
    fn test_deserialize_truncated_header() {
        let data = b"ZBK1";
        let result = BackupHeader::deserialize(data);
        assert!(result.is_err());
        match result.unwrap_err() {
            FormatError::TruncatedHeader(_) => {}
            e => panic!("expected TruncatedHeader, got {:?}", e),
        }
    }

    #[test]
    fn test_deserialize_invalid_magic() {
        let mut data = vec![0u8; BackupHeader::SERIALIZED_SIZE];
        data[..4].copy_from_slice(b"XXXX");
        let result = BackupHeader::deserialize(&data);
        assert!(result.is_err());
        match result.unwrap_err() {
            FormatError::InvalidMagic(_) => {}
            e => panic!("expected InvalidMagic, got {:?}", e),
        }
    }

    #[test]
    fn test_derive_key_consistency() {
        let salt = generate_salt();
        let key1 = derive_backup_key("password123", &salt).unwrap();
        let key2 = derive_backup_key("password123", &salt).unwrap();
        assert_eq!(key1, key2);
    }

    #[test]
    fn test_derive_key_different_passwords() {
        let salt = generate_salt();
        let key1 = derive_backup_key("password1", &salt).unwrap();
        let key2 = derive_backup_key("password2", &salt).unwrap();
        assert_ne!(key1, key2);
    }

    #[test]
    fn test_derive_key_different_salts() {
        let salt1 = generate_salt();
        let salt2 = generate_salt();
        let key1 = derive_backup_key("same_password", &salt1).unwrap();
        let key2 = derive_backup_key("same_password", &salt2).unwrap();
        assert_ne!(key1, key2);
    }

    #[test]
    fn test_encrypt_decrypt_roundtrip() {
        let key = [0u8; KEY_LEN];
        let nonce = generate_nonce();
        let plaintext = b"hello world, this is a test plaintext";

        let ciphertext = encrypt_payload(&key, &nonce, plaintext).unwrap();
        let decrypted = decrypt_payload(&key, &nonce, &ciphertext).unwrap();

        assert_eq!(decrypted, plaintext);
    }

    #[test]
    fn test_encrypt_produces_different_ciphertext() {
        let key = [0u8; KEY_LEN];
        let nonce1 = generate_nonce();
        let nonce2 = generate_nonce();
        let plaintext = b"same plaintext";

        let ct1 = encrypt_payload(&key, &nonce1, plaintext).unwrap();
        let ct2 = encrypt_payload(&key, &nonce2, plaintext).unwrap();
        assert_ne!(ct1, ct2);
    }

    #[test]
    fn test_decrypt_with_wrong_key_fails() {
        let key1 = [0u8; KEY_LEN];
        let key2 = [1u8; KEY_LEN];
        let nonce = generate_nonce();
        let plaintext = b"secret data";

        let ciphertext = encrypt_payload(&key1, &nonce, plaintext).unwrap();
        let result = decrypt_payload(&key2, &nonce, &ciphertext);
        assert!(result.is_err());
    }

    #[test]
    fn test_archive_build_parse_roundtrip() {
        let db_bytes = b"fake db content";
        let profile_bytes = b"{\"name\":\"test\"}";
        let avatar_bytes = b"fake webp data";

        let archive = build_archive(db_bytes, Some(profile_bytes), Some(avatar_bytes), None).unwrap();
        let parsed = parse_archive(&archive).unwrap();

        assert_eq!(parsed.database.unwrap(), db_bytes);
        assert_eq!(parsed.profile.unwrap(), profile_bytes);
        assert_eq!(parsed.avatar.unwrap(), avatar_bytes);
    }

    #[test]
    fn test_archive_without_profile_and_avatar() {
        let db_bytes = b"db only";

        let archive = build_archive(db_bytes, None, None, None).unwrap();
        let parsed = parse_archive(&archive).unwrap();

        assert_eq!(parsed.database.unwrap(), db_bytes);
        assert!(parsed.profile.is_none());
        assert!(parsed.avatar.is_none());
    }

    #[test]
    fn test_write_read_backup_file_roundtrip() {
        let temp_dir = std::env::temp_dir().join("zanthea_test_backup");
        std::fs::create_dir_all(&temp_dir).ok();
        let backup_path = temp_dir.join("test.zbk");

        let header = BackupHeader {
            format_version: FORMAT_VERSION,
            kdf: 1,
            kdf_memory_cost: KDF_MEMORY_COST,
            kdf_iterations: KDF_ITERATIONS,
            kdf_parallelism: KDF_PARALLELISM,
            salt: generate_salt(),
            nonce: generate_nonce(),
            payload_len: 100,
        };
        let encrypted_payload = vec![1u8; 100];

        write_backup_file(&backup_path, &header, &encrypted_payload).unwrap();

        let (read_header, read_payload) = read_backup_file(&backup_path).unwrap();

        assert_eq!(read_header.format_version, header.format_version);
        assert_eq!(read_header.kdf, header.kdf);
        assert_eq!(read_header.salt, header.salt);
        assert_eq!(read_header.nonce, header.nonce);
        assert_eq!(read_header.payload_len, header.payload_len);
        assert_eq!(read_payload, encrypted_payload);

    }

    #[test]
    fn test_read_backup_file_too_small() {
        let backup_path = std::env::temp_dir().join(format!("too_small_{:?}.zbk", std::thread::current().id()));

        std::fs::write(&backup_path, b"small").unwrap();

        let result = read_backup_file(&backup_path);
        assert!(result.is_err());

    }

    #[test]
    fn test_payload_length_mismatch() {
        let temp_dir = std::env::temp_dir().join("zanthea_test_backup");
        std::fs::create_dir_all(&temp_dir).ok();
        let backup_path = temp_dir.join("mismatch.zbk");

        let header = BackupHeader {
            format_version: FORMAT_VERSION,
            kdf: 1,
            kdf_memory_cost: KDF_MEMORY_COST,
            kdf_iterations: KDF_ITERATIONS,
            kdf_parallelism: KDF_PARALLELISM,
            salt: generate_salt(),
            nonce: generate_nonce(),
            payload_len: 999,
        };
        let encrypted_payload = vec![1u8; 10];

        write_backup_file(&backup_path, &header, &encrypted_payload).unwrap();

        let result = read_backup_file(&backup_path);
        assert!(result.is_err());

    }
}
