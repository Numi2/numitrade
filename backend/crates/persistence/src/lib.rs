use std::path::{Path, PathBuf};

use anyhow::Result;
use serde::{Deserialize, Serialize};
use shared::{MarketEvent, OrderEvent};
use tokio::{
    fs::{self, File},
    io::{AsyncBufReadExt, AsyncSeekExt, AsyncWriteExt, BufReader},
};

/// Append-only log for market and order events.
#[derive(Clone)]
pub struct AppendLog {
    path: PathBuf,
}

impl AppendLog {
    pub fn new(path: impl AsRef<Path>) -> Self {
        Self {
            path: path.as_ref().to_path_buf(),
        }
    }

    pub async fn append_order(&self, evt: &OrderEvent) -> Result<()> {
        self.append(LogLine::Order(evt)).await
    }

    pub async fn append_market(&self, evt: &MarketEvent) -> Result<()> {
        self.append(LogLine::Market(evt)).await
    }

    async fn append(&self, line: LogLine<'_>) -> Result<()> {
        if let Some(parent) = self.path.parent() {
            fs::create_dir_all(parent).await?;
        }
        let mut file = File::options()
            .create(true)
            .append(true)
            .open(&self.path)
            .await?;
        let payload = serde_json::to_string(&line)?;
        file.write_all(payload.as_bytes()).await?;
        file.write_all(b"\n").await?;
        file.flush().await?;
        Ok(())
    }

    pub async fn replay(&self) -> Result<Vec<ReplayEvent>> {
        if !self.path.exists() {
            return Ok(Vec::new());
        }
        let file = File::open(&self.path).await?;
        let mut reader = BufReader::new(file);
        reader.seek(std::io::SeekFrom::Start(0)).await?;
        let mut out = Vec::new();
        let mut buf = String::new();
        while reader.read_line(&mut buf).await? > 0 {
            if let Ok(evt) = serde_json::from_str::<ReplayEvent>(&buf) {
                out.push(evt);
            }
            buf.clear();
        }
        Ok(out)
    }
}

#[derive(Serialize)]
#[serde(untagged)]
enum LogLine<'a> {
    Order(&'a OrderEvent),
    Market(&'a MarketEvent),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind")]
pub enum ReplayEvent {
    Order(OrderEvent),
    Market(MarketEvent),
}
