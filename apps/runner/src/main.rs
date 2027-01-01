use std::ffi::OsStr;

use patina_runner::{StartupError, serve, workspace};
use tokio::{
    io::{self, AsyncReadExt, AsyncWriteExt},
    runtime::Builder,
};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mode = std::env::args_os().nth(1);
    #[cfg(target_os = "linux")]
    if mode.as_deref() == Some(OsStr::new("--supervise")) {
        return Ok(patina_runner::supervisor::run()?);
    }
    let waiting = mode.as_deref() == Some(OsStr::new("--wait-for-lease"));
    if let Some(mode) = mode.filter(|_| !waiting) {
        workspace::run(&mode)?;
        return Ok(());
    }
    let runtime = Builder::new_current_thread().enable_all().build()?;
    let result = runtime.block_on(async {
        let mut input = io::stdin();
        let mut output = io::stdout();
        // The launcher owns this pipe until promotion and sends only an activation byte.
        if waiting {
            output.write_u8(1).await?;
            output.flush().await?;
            if input.read_u8().await? != 1 {
                return Err(StartupError::Lease);
            }
        }
        serve(input, output).await
    });
    // Stdin reads may still be blocked after the protocol has shut down.
    runtime.shutdown_background();
    Ok(result?)
}
