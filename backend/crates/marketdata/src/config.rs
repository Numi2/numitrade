use anyhow::{Context, Result};
use std::env;

/// Runtime configuration for Massive market data integrations.
#[derive(Debug, Clone)]
pub struct MassiveConfig {
    pub api_key: String,
    pub rest_base_url: String,
    pub ws_base_url: String,
    pub s3_access_key_id: String,
    pub s3_secret_access_key: String,
    pub s3_endpoint: String,
    pub s3_bucket: String,
}

impl MassiveConfig {
    pub fn from_env() -> Result<Self> {
        // Allow either the canonical key or the `.env.local` variable name
        let api_key = env::var("MASSIVE_API_KEY")
            .or_else(|_| env::var("MASSIVE_API_PY"))
            .or_else(|_| env::var("massive_api_py"))
            .context("MASSIVE_API_KEY missing (try MASSIVE_API_KEY or MASSIVE_API_PY/massive_api_py)")?;
        let rest_base_url =
            env::var("MASSIVE_API_BASE_URL").context("MASSIVE_API_BASE_URL missing")?;
        let ws_base_url = env::var("MASSIVE_WS_BASE_URL").context("MASSIVE_WS_BASE_URL missing")?;
        let s3_access_key_id =
            env::var("MASSIVE_S3_ACCESS_KEY_ID").context("MASSIVE_S3_ACCESS_KEY_ID missing")?;
        let s3_secret_access_key = env::var("MASSIVE_S3_SECRET_ACCESS_KEY")
            .context("MASSIVE_S3_SECRET_ACCESS_KEY missing")?;
        let s3_endpoint =
            env::var("MASSIVE_S3_ENDPOINT").unwrap_or_else(|_| "https://files.massive.com".into());
        let s3_bucket = env::var("MASSIVE_S3_BUCKET").unwrap_or_else(|_| "flatfiles".into());

        let cfg = Self {
            api_key,
            rest_base_url,
            ws_base_url,
            s3_access_key_id,
            s3_secret_access_key,
            s3_endpoint,
            s3_bucket,
        };
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn validate(&self) -> Result<()> {
        if self.api_key.trim().is_empty() {
            anyhow::bail!("MASSIVE_API_KEY cannot be empty");
        }
        if self.rest_base_url.trim().is_empty() {
            anyhow::bail!("MASSIVE_API_BASE_URL cannot be empty");
        }
        if self.ws_base_url.trim().is_empty() {
            anyhow::bail!("MASSIVE_WS_BASE_URL cannot be empty");
        }
        if self.s3_access_key_id.trim().is_empty() || self.s3_secret_access_key.trim().is_empty() {
            anyhow::bail!("Massive S3 credentials cannot be empty");
        }
        if self.s3_endpoint.trim().is_empty() {
            anyhow::bail!("MASSIVE_S3_ENDPOINT cannot be empty");
        }
        if self.s3_bucket.trim().is_empty() {
            anyhow::bail!("MASSIVE_S3_BUCKET cannot be empty");
        }
        Ok(())
    }
}
