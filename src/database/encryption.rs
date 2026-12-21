use aes_gcm::{
    Aes256Gcm, Key, Nonce,
    aead::{Aead, KeyInit},
};
use anyhow::{Context, Result, anyhow};
use argon2::{Argon2, Params};
use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};
use rand::Rng;
use rand::RngCore;
use zeroize::Zeroize;

use crate::models::Vault;

pub const VAULT_VERSION: i32 = 1;

#[derive(Debug, Clone)]
pub struct VaultMeta {
    pub id: i64,
    pub salt: [u8; 16],
    pub argon_memory_cost: u32,
    pub argon_iterations: u32,
    pub argon_parallelism: u32,
    pub created_at: String,
    pub version: i32,
}

impl VaultMeta {
    pub fn new(salt: [u8; 16]) -> Self {
        let now = chrono::Utc::now().to_rfc3339();
        Self {
            id: 1,
            salt,
            argon_memory_cost: 65536,
            argon_iterations: 3,
            argon_parallelism: 1,
            created_at: now,
            version: VAULT_VERSION,
        }
    }

    pub fn argon2_params(&self) -> Result<Params> {
        Params::new(
            self.argon_memory_cost,
            self.argon_iterations,
            self.argon_parallelism,
            Some(32),
        )
        .map_err(|e| anyhow!("Invalid Argon2 parameters: {}", e))
    }
}

#[derive(Debug, Clone)]
pub struct SecureKey {
    inner: std::sync::Arc<[u8; 32]>,
}

impl SecureKey {
    pub fn new(bytes: [u8; 32]) -> Self {
        Self {
            inner: std::sync::Arc::new(bytes),
        }
    }

    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.inner
    }
}

impl AsRef<[u8]> for SecureKey {
    fn as_ref(&self) -> &[u8] {
        self.inner.as_ref()
    }
}

pub fn generate_salt() -> [u8; 16] {
    let mut salt = [0u8; 16];
    rand::thread_rng().fill_bytes(&mut salt);
    salt
}

pub fn derive_key(password: &str, salt: &[u8; 16], vault: &VaultMeta) -> Result<SecureKey> {
    let params = vault.argon2_params()?;
    let argon2 = Argon2::new(argon2::Algorithm::Argon2id, argon2::Version::V0x13, params);

    let mut key_bytes = [0u8; 32];
    argon2
        .hash_password_into(password.as_bytes(), salt, &mut key_bytes)
        .map_err(|e| anyhow!("Key derivation failed: {}", e))?;

    Ok(SecureKey::new(key_bytes))
}

pub fn encrypt(key: &SecureKey, plaintext: &str) -> Result<String> {
    let cipher = Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(key.as_bytes()));
    let nonce_bytes = rand::thread_rng().r#gen::<[u8; 12]>();
    let nonce = Nonce::from_slice(&nonce_bytes);

    let ciphertext = cipher
        .encrypt(nonce, plaintext.as_bytes())
        .map_err(|e| anyhow!("Encryption failed: {}", e))?;

    let mut result = nonce_bytes.to_vec();
    result.extend_from_slice(&ciphertext);
    Ok(BASE64.encode(result))
}

pub fn decrypt(key: &SecureKey, ciphertext_b64: &str) -> Result<String> {
    let data = BASE64
        .decode(ciphertext_b64)
        .context("Invalid base64 ciphertext")?;
    if data.len() < 12 {
        anyhow::bail!("Ciphertext too short");
    }

    let (nonce_bytes, ciphertext) = data.split_at(12);
    let nonce = Nonce::from_slice(nonce_bytes);
    let cipher = Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(key.as_bytes()));

    let plaintext = cipher
        .decrypt(nonce, ciphertext)
        .map_err(|e| anyhow!("Decryption failed: {}", e))?;

    String::from_utf8(plaintext).context("Decrypted data is not valid UTF-8")
}
