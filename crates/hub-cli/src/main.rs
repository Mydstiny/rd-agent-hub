use anyhow::Result;
use std::env;

#[tokio::main]
async fn main() -> Result<()> {
    let mut args = env::args().skip(1);
    match args.next().as_deref() {
        Some("doctor") => {
            let cfg = hub_core::HubConfig::default();
            let report = serde_json::json!({
                "version": env!("CARGO_PKG_VERSION"),
                "protocol": hub_proto::PROTOCOL_VERSION,
                "defaultPort": cfg.port,
                "status": "skeleton"
            });
            println!("{}", serde_json::to_string_pretty(&report)?);
        }
        Some("status") => {
            println!(
                "RD Agent Hub CLI v{} (M0 skeleton)",
                env!("CARGO_PKG_VERSION")
            );
        }
        Some(cmd) => {
            eprintln!("Command '{cmd}' will be wired in upcoming milestones (M1+).");
        }
        None => {
            println!("Usage: hub-cli <doctor|status|pair|smoke|record|export-diagnostics>");
        }
    }
    Ok(())
}
