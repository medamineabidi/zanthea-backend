use serde::Serialize;

#[derive(Serialize)]
pub struct VaultStatusResponse {
    pub initialized: bool,
    pub unlocked: bool,
}

#[derive(Serialize)]
pub struct VaultCreateResponse {
    pub success: bool,
}

#[derive(Serialize)]
pub struct VaultUnlockResponse {
    pub success: bool,
}

#[derive(Serialize)]
pub struct VaultLockResponse {
    pub success: bool,
}

#[derive(Serialize)]
pub struct VaultErrorResponse {
    pub error: String,
}
