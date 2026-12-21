use serde::{Deserialize, Serialize};
use sqlx::FromRow;

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct Vault {
    pub id: i64,
    pub salt: String,
    pub argon_memory_cost: i64,
    pub argon_iterations: i64,
    pub argon_parallelism: i64,
    pub created_at: String,
    pub version: i64,
    pub verification_token: String,
    pub recovery_salt: String,
    pub recovery_verification_token: String,
}
