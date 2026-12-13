use std::{io, path::PathBuf};

use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::{LeaseIdentity, LeaseToken, Limits};

const MAX_BYTES: usize = 4096;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Bootstrap {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub socket: Option<PathBuf>,
    pub lease: LeaseIdentity,
    pub token: LeaseToken,
    pub lease_ms: u64,
    #[serde(default)]
    pub limits: Limits,
}

#[derive(Debug, Error)]
pub enum BootstrapError {
    #[error("invalid runner bootstrap")]
    Invalid,
    #[error("runner bootstrap I/O failed")]
    Io(#[from] io::Error),
}

impl Bootstrap {
    pub async fn read(input: &mut (impl AsyncRead + Unpin)) -> Result<Self, BootstrapError> {
        let length = input.read_u32().await? as usize;
        if !(1..=MAX_BYTES).contains(&length) {
            return Err(BootstrapError::Invalid);
        }
        let mut data = vec![0; length];
        input.read_exact(&mut data).await?;
        serde_json::from_slice(&data).map_err(|_| BootstrapError::Invalid)
    }

    pub async fn write(
        &self,
        output: &mut (impl AsyncWrite + Unpin),
    ) -> Result<(), BootstrapError> {
        let data = serde_json::to_vec(self).map_err(|_| BootstrapError::Invalid)?;
        let length = u32::try_from(data.len())
            .ok()
            .filter(|_| (1..=MAX_BYTES).contains(&data.len()))
            .ok_or(BootstrapError::Invalid)?;
        output.write_u32(length).await?;
        output.write_all(&data).await?;
        output.flush().await?;
        Ok(())
    }
}
