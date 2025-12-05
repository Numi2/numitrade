use std::time::Duration;

use reqwest::StatusCode;
use thiserror::Error;

/// Errors produced by Massive REST client operations.
#[derive(Debug, Error)]
pub enum RestError {
    #[error("http {status}: {message}")]
    HttpStatus { status: StatusCode, message: String },
    #[error("rate limited; retry after {retry_after:?}")]
    RateLimited { retry_after: Option<Duration> },
    #[error("network error: {0}")]
    Transport(#[from] reqwest::Error),
    #[error("decode error: {0}")]
    Decode(#[from] serde_json::Error),
}

/// Errors produced while consuming Massive WebSocket streams.
#[derive(Debug, Error)]
pub enum WsError {
    #[error("websocket connection failed: {0}")]
    Connect(String),
    #[error("websocket stream error: {0}")]
    Stream(String),
    #[error("decode error: {0}")]
    Decode(#[from] serde_json::Error),
}

/// Errors produced while interacting with Massive flat files (S3).
#[derive(Debug, Error)]
pub enum FlatFileError {
    #[error("s3 error: {0}")]
    S3(String),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("csv error: {0}")]
    Csv(#[from] csv_async::Error),
    #[error("invalid data: {0}")]
    Invalid(String),
}

/// Top-level provider errors.
#[derive(Debug, Error)]
pub enum ProviderError {
    #[error(transparent)]
    Rest(#[from] RestError),
    #[error(transparent)]
    Ws(#[from] WsError),
    #[error(transparent)]
    FlatFile(#[from] FlatFileError),
    #[error("{0}")]
    Other(String),
}
