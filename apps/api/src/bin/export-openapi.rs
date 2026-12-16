use std::io::{self, Write as _};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args_os().skip(1);
    let document = match (args.next(), args.next()) {
        (None, None) => patina_api::openapi_document()?,
        (Some(flag), None) if flag == "--admin" => patina_api::admin_openapi_document()?,
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "usage: export-openapi [--admin]",
            )
            .into());
        }
    };
    let mut output = io::stdout().lock();
    serde_json::to_writer_pretty(&mut output, &document)?;
    output.write_all(b"\n")?;
    Ok(())
}
