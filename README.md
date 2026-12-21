<h1 align="center">Zanthea Backend</h1>

<p align="center">
  A Rust-powered local API for Zanthea's desktop investment portfolio tracker.
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Language-Rust-orange">
  <img src="https://img.shields.io/badge/Framework-Axum-blue">
  <img src="https://img.shields.io/badge/Database-SQLite-blue">
  <img src="https://img.shields.io/badge/License-MIT-green">
</p>

Zanthea Backend is the Rust service for the Zanthea desktop portfolio tracker. It provides the local HTTP API used by the Tauri desktop application, including portfolio data, transactions, market data, snapshots, backups, and vault-related operations.

## Responsibilities

- Axum HTTP API and middleware
- SQLite persistence through SQLx
- Portfolio, transaction, lot, and snapshot calculations
- Market data providers and caching
- Backup creation, restore, and encryption support
- Vault and authentication support
- Background rebuild and maintenance jobs

## Technology stack

- Rust
- Axum
- Tokio
- SQLx
- SQLite
- Argon2, AES-GCM, and related cryptographic crates

## Repository structure

```text
src/
  api/          HTTP handlers
  backup/       Backup and restore logic
  cache/        In-memory and persistent caches
  config/       Application configuration
  database/     SQLite connection, migrations, repositories
  providers/    Market data providers
  routes/       Axum route registration
  services/     Business logic
migrations/     SQLite migrations
.sqlx/          SQLx offline query cache
```

## Related Repository

- [Zanthea](https://github.com/medamineabidi/zanthea) — React frontend and Tauri desktop application powered by this backend.

## Prerequisites

- Rust toolchain

SQLite access is handled through SQLx.

## Development

Build the backend:

```bash
cargo build
```

Run checks:

```bash
cargo check --offline
```

Run tests:

```bash
cargo test --offline
```

Build a release binary:

```bash
cargo build --release
```

The backend can run independently with `cargo run`. It listens on `127.0.0.1:3000` by default. The port can be changed with the `PORT` environment variable.

## Configuration and data storage

Application data is stored under:

```text
%APPDATA%\com.zanthea.app
```

This includes the SQLite database, `config.json`, persistent JSON caches, and temporary backup files.

Provider configuration is stored in:

```text
%APPDATA%\com.zanthea.app\config.json
```

The path can be overridden with `ZANTHEA_CONFIG_PATH`.

## Provider Configuration

The backend loads provider credentials from `config.json` using `load_provider_config()`. The frontend settings UI writes these values through the backend configuration API.

Required providers:
- CoinGecko
- Finnhub
- TwelveData

Optional providers:
- Massive
- EODHD
- Logo.dev

Keyless providers:
- CoinCap
- Frankfurter

Credentials are stored locally in `config.json`. They are not expected to be supplied through environment variables. The `ZANTHEA_API_TOKEN` environment variable controls API authentication, not provider credentials.

The backend and frontend share the same configuration file through the local API. Changes saved in the UI are written to `config.json` and take effect after restarting Zanthea.

Encrypted backups include `config.json`, so provider credentials are protected by the backup password when exported. The configuration file and SQLite database are not encrypted at rest.

Required providers are CoinGecko, Finnhub, and TwelveData. Massive, EODHD, and Logo.dev are optional. CoinCap and Frankfurter are keyless.

The backend requires `ZANTHEA_API_TOKEN` in release builds. In debug builds, unauthenticated development mode can be enabled explicitly with `ZANTHEA_ALLOW_UNAUTHENTICATED_DEV=1`.

## Database and migrations

The backend uses SQLite through SQLx. Schema changes are applied through SQL migrations in `migrations/`. The `.sqlx/` directory is retained for offline SQLx compilation.

## Testing

Run the full backend suite:

```bash
cargo test --offline
```

The test suite includes service, repository, migration, backup, cache, and concurrency tests.

## Security considerations

- The backend is intended to bind to localhost.
- Protected routes require an API token.
- Vault passwords are handled with Argon2.
- Backup and restore operations include validation and AES-GCM encryption for backup payloads.
- The SQLite database and JSON cache files are not encrypted at rest.
- CORS origin defaults to `http://localhost:1420` and can be configured with `CORS_ORIGIN`.

## Licensing

This project is licensed under the MIT License. See `LICENSE`.

Third-party components are documented in `THIRD-PARTY-NOTICES.md`.

## Support Zanthea

Zanthea is free and open-source. If you find the project useful and would like to support its continued development, consider making a donation.

**Bitcoin (BTC)**

```text
bc1qs2peupf3a8ql8n2uptwfqlqndndgz6jvptxv6c
```

Thank you for supporting independent open-source development!
