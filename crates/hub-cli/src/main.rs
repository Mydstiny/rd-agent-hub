use anyhow::{Context, Result, bail};
use hub_core::{HubPaths, HubRuntime, MdnsAdvertiser, RuntimeTuning, init_logging, start_server};
use std::env;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use tokio::io::{AsyncBufReadExt, BufReader};

struct CliArgs {
    cmd: Option<String>,
    positional: Vec<String>,
    data_dir: Option<PathBuf>,
    port: Option<u16>,
    roots: Vec<PathBuf>,
    no_mdns: bool,
    dev_echo: bool,
    json: bool,
}

fn parse_args() -> Result<CliArgs> {
    let mut raw = env::args().skip(1).peekable();
    let mut cmd = None;
    let mut positional = Vec::new();
    let mut data_dir = env::var("RD_AGENT_HUB_DATA_DIR")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .map(PathBuf::from);
    let mut port = env::var("RD_AGENT_HUB_PORT")
        .ok()
        .and_then(|s| s.parse::<u16>().ok());
    let mut roots = Vec::new();
    let mut no_mdns = false;
    let mut dev_echo = env::var("RD_AGENT_HUB_DEV_ECHO").is_ok_and(|v| v == "1" || v == "true");
    let mut json = false;

    while let Some(arg) = raw.next() {
        match arg.as_str() {
            "--data-dir" => {
                let val = raw.next().context("--data-dir requires a path")?;
                data_dir = Some(PathBuf::from(val));
            }
            "--port" => {
                let val = raw.next().context("--port requires a port number")?;
                port = Some(val.parse::<u16>().context("invalid --port value")?);
            }
            "--root" => {
                let val = raw.next().context("--root requires a directory path")?;
                roots.push(PathBuf::from(val));
            }
            "--no-mdns" => no_mdns = true,
            "--dev-echo" => dev_echo = true,
            "--json" => json = true,
            "--help" | "-h" => {
                cmd = Some("help".to_string());
            }
            other if !other.starts_with('-') && cmd.is_none() => {
                cmd = Some(other.to_string());
            }
            other if !other.starts_with('-') => {
                positional.push(other.to_string());
            }
            other => bail!("unknown argument: {other}"),
        }
    }

    Ok(CliArgs {
        cmd,
        positional,
        data_dir,
        port,
        roots,
        no_mdns,
        dev_echo,
        json,
    })
}

fn resolve_paths(data_dir: Option<PathBuf>) -> Result<HubPaths> {
    match data_dir {
        Some(dir) => Ok(HubPaths::from_root(dir)),
        None => Ok(HubPaths::default_os()?),
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = parse_args()?;
    match args.cmd.as_deref() {
        Some("doctor") => cmd_doctor(args).await,
        Some("status") => cmd_status(args).await,
        Some("pair") => cmd_pair(args).await,
        Some("serve") => cmd_serve(args).await,
        Some("storage") => cmd_storage(args).await,
        Some("export-diagnostics") => cmd_export_diagnostics(args).await,
        Some("help") | None => {
            print_usage();
            Ok(())
        }
        Some(other) => {
            eprintln!("Command '{other}' is scheduled for upcoming milestones.");
            print_usage();
            Ok(())
        }
    }
}

fn print_usage() {
    println!(
        "RD Agent Hub CLI v{}\n\nUsage:\n  hub-cli doctor [--data-dir <dir>] [--json]\n  hub-cli status [--data-dir <dir>] [--json]\n  hub-cli pair   [--data-dir <dir>] [--port <port>]\n  hub-cli serve  [--data-dir <dir>] [--port <port>] [--root <dir>...] [--no-mdns]\n  hub-cli storage [--data-dir <dir>] [--json]\n  hub-cli export-diagnostics <output-path> [--data-dir <dir>]",
        env!("CARGO_PKG_VERSION")
    );
}

async fn cmd_storage(args: CliArgs) -> Result<()> {
    let paths = resolve_paths(args.data_dir)?;
    let tuning = RuntimeTuning {
        skip_login_env_capture: true,
        ..RuntimeTuning::default()
    };
    let rt = HubRuntime::start(paths, tuning).await?;
    let stats = rt.storage_stats()?;
    if args.json {
        println!("{}", serde_json::to_string_pretty(&stats)?);
    } else {
        println!("RD Agent Hub storage");
        println!(
            "  SQLite DB : {} bytes (+ {} WAL)",
            stats.db_bytes, stats.wal_bytes
        );
        println!(
            "  Blobs     : {} files ({} bytes)",
            stats.blobs_count, stats.blobs_bytes
        );
        println!(
            "  Worktrees : {} dirs ({} bytes)",
            stats.worktrees.len(),
            stats.worktrees_bytes
        );
    }
    Ok(())
}

async fn cmd_export_diagnostics(args: CliArgs) -> Result<()> {
    let out_path = args
        .positional
        .first()
        .context("export-diagnostics requires an <output-path> argument")?;
    let paths = resolve_paths(args.data_dir)?;
    let rt = HubRuntime::start(paths, RuntimeTuning::default()).await?;
    let bundle = rt.export_diagnostics(std::path::Path::new(out_path))?;
    println!(
        "Exported redacted diagnostics ({} log excerpts, {} tables) to {}",
        bundle.logs.len(),
        bundle.storage.table_counts.len(),
        out_path
    );
    Ok(())
}

async fn cmd_doctor(args: CliArgs) -> Result<()> {
    let paths = resolve_paths(args.data_dir)?;
    let rt = HubRuntime::start(paths.clone(), RuntimeTuning::default()).await?;
    let reports = rt.doctor_reports();
    let cfg = rt.config.read().unwrap().clone();
    let devices = rt.db.list_devices()?;
    let roots = rt.db.list_roots()?;
    let tables = rt.db.table_names()?;
    let hub_info = rt.build_hub_info(None);

    let report = serde_json::json!({
        "version": env!("CARGO_PKG_VERSION"),
        "protocol": hub_proto::PROTOCOL_VERSION,
        "instance": rt.pki.instance_id(),
        "serverName": rt.pki.server_name(),
        "caFingerprint": rt.pki.ca_fingerprint_b64url(),
        "dataDir": paths.root().to_string_lossy(),
        "port": cfg.port,
        "os": hub_info.os,
        "ghAvailable": hub_info.features.gh,
        "addresses": hub_info.addresses,
        "rootsCount": roots.len(),
        "pairedDevicesCount": devices.iter().filter(|d| !d.revoked).count(),
        "schemaVersion": rt.db.schema_version()?,
        "tableCount": tables.len(),
        "harnesses": reports,
    });

    if args.json {
        println!("{}", serde_json::to_string_pretty(&report)?);
    } else {
        println!("RD Agent Hub doctor v{}", env!("CARGO_PKG_VERSION"));
        println!("  Data dir    : {}", paths.root().display());
        println!("  Instance ID : {}", rt.pki.instance_id());
        println!("  Server Name : {}", rt.pki.server_name());
        println!("  CA SHA-256  : {}", rt.pki.ca_fingerprint_b64url());
        println!(
            "  Database    : schema v{} ({} tables, WAL={})",
            rt.db.schema_version()?,
            tables.len(),
            rt.db.journal_mode()?
        );
        println!(
            "  Paired devs : {}",
            devices.iter().filter(|d| !d.revoked).count()
        );
        println!("  Roots       : {}", roots.len());
        println!("  Harnesses   :");
        for h in &reports {
            println!(
                "    - {:6} installed={:<5} adapter={:<5} version={:<14} untested={}",
                format!("{:?}", h.id).to_lowercase(),
                h.installed,
                h.adapter_registered,
                h.version.as_deref().unwrap_or("-"),
                h.untested
            );
        }
    }
    Ok(())
}

async fn cmd_status(args: CliArgs) -> Result<()> {
    let paths = resolve_paths(args.data_dir)?;
    let tuning = RuntimeTuning {
        skip_login_env_capture: true,
        ..RuntimeTuning::default()
    };
    let rt = HubRuntime::start(paths.clone(), tuning).await?;
    let cfg = rt.config.read().unwrap().clone();
    let devices = rt.db.list_devices()?;
    let sessions = rt.db.list_sessions()?;
    let roots = rt.db.list_roots()?;

    let status = serde_json::json!({
        "version": env!("CARGO_PKG_VERSION"),
        "protocol": hub_proto::PROTOCOL_VERSION,
        "instance": rt.pki.instance_id(),
        "serverName": rt.pki.server_name(),
        "port": cfg.port,
        "paused": cfg.paused,
        "discoveryPairing": cfg.discovery_pairing,
        "activeDevices": devices.iter().filter(|d| !d.revoked).count(),
        "sessions": sessions.len(),
        "roots": roots,
        "addresses": rt.advertised_addresses(),
    });

    if args.json {
        println!("{}", serde_json::to_string_pretty(&status)?);
    } else {
        println!("RD Agent Hub status v{}", env!("CARGO_PKG_VERSION"));
        println!("  Instance   : {}", rt.pki.instance_id());
        println!("  ServerName : {}", rt.pki.server_name());
        println!("  Port       : {}", cfg.port);
        println!(
            "  Devices    : {} active / {} total",
            devices.iter().filter(|d| !d.revoked).count(),
            devices.len()
        );
        println!("  Sessions   : {}", sessions.len());
        println!("  Roots      : {}", roots.len());
    }
    Ok(())
}

async fn cmd_pair(args: CliArgs) -> Result<()> {
    let paths = resolve_paths(args.data_dir)?;
    let tuning = RuntimeTuning {
        skip_login_env_capture: true,
        ..RuntimeTuning::default()
    };
    let rt = HubRuntime::start(paths, tuning).await?;
    if let Some(p) = args.port {
        rt.set_bound_port(p);
    }
    let invite = rt.create_pair_invite()?;
    println!("{}", invite.qr_unicode);
    println!("Pairing URI (valid 120s, expires {}):", invite.expires_at);
    println!("{}", invite.uri);
    Ok(())
}

async fn cmd_serve(args: CliArgs) -> Result<()> {
    let paths = resolve_paths(args.data_dir)?;
    let _log_guard = init_logging(&paths, "info");
    let rt = HubRuntime::start(paths.clone(), RuntimeTuning::default()).await?;

    for root in &args.roots {
        let canon = rt.add_root(root)?;
        println!("Allowed root registered: {}", canon.display());
    }

    let port = args.port.unwrap_or_else(|| rt.config.read().unwrap().port);
    let bind_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), port);
    let server = start_server(rt.clone(), bind_addr).await?;
    let actual_port = server.local_addr.port();

    let mdns = if args.no_mdns {
        None
    } else {
        let discovery_pairing = rt.config.read().unwrap().discovery_pairing;
        match MdnsAdvertiser::start(
            rt.pki.instance_id(),
            &rt.host_name(),
            actual_port,
            discovery_pairing,
        ) {
            Ok(adv) => Some(adv),
            Err(e) => {
                eprintln!("Warning: mDNS advertisement unavailable: {e}");
                None
            }
        }
    };

    println!("RD Agent Hub serving on {}", server.local_addr);
    if cfg!(feature = "dev-echo") {
        println!("  Dev Echo    : enabled (EchoAdapter registered)");
    } else if args.dev_echo {
        eprintln!(
            "Warning: --dev-echo requested, but hub-cli was compiled without `--features dev-echo`"
        );
    }
    println!("  Instance ID : {}", rt.pki.instance_id());
    println!("  Server Name : {}", rt.pki.server_name());
    println!("  CA SHA-256  : {}", rt.pki.ca_fingerprint_b64url());
    println!("  Data Dir    : {}", paths.root().display());
    let addrs = rt.advertised_addresses();
    for a in &addrs {
        println!("  Address     : [{:?}] {}:{}", a.t, a.h, actual_port);
    }
    if let Ok(invite) = rt.create_pair_invite() {
        println!("\nInitial pairing QR (valid 120s):\n{}", invite.qr_unicode);
        println!("Pair URI: {}\n", invite.uri);
    }
    println!(
        "Commands: 'pair' (new QR), 'approve' / 'deny' (pending SAS), 'status', or Ctrl+C to quit."
    );

    let rt_cmd = rt.clone();
    tokio::spawn(async move {
        let stdin = BufReader::new(tokio::io::stdin());
        let mut lines = stdin.lines();
        while let Ok(Some(line)) = lines.next_line().await {
            match line.trim() {
                "pair" => match rt_cmd.create_pair_invite() {
                    Ok(inv) => {
                        println!("\n{}\nPair URI: {}\n", inv.qr_unicode, inv.uri);
                    }
                    Err(e) => eprintln!("pair error: {e}"),
                },
                "approve" => {
                    if let Some(view) = rt_cmd.pending_pair_view() {
                        match rt_cmd.approve_pending_pair(&view.pair_id) {
                            Ok(()) => println!(
                                "Approved pairing for '{}' (SAS={})",
                                view.device_name,
                                view.sas.as_deref().unwrap_or("-")
                            ),
                            Err(e) => eprintln!("approve error: {e}"),
                        }
                    } else {
                        println!("No pending discovery pairing request.");
                    }
                }
                "deny" => {
                    if let Some(view) = rt_cmd.pending_pair_view() {
                        match rt_cmd.deny_pending_pair(&view.pair_id) {
                            Ok(()) => println!("Denied pairing for '{}'", view.device_name),
                            Err(e) => eprintln!("deny error: {e}"),
                        }
                    } else {
                        println!("No pending discovery pairing request.");
                    }
                }
                "status" => {
                    println!(
                        "Connections: {}, Managed sessions: {}, Rejected peers: {}",
                        rt_cmd.active_connection_count(),
                        rt_cmd.managed_session_count().await,
                        rt_cmd
                            .rejected_connections
                            .load(std::sync::atomic::Ordering::Relaxed)
                    );
                    if let Some(view) = rt_cmd.pending_pair_view() {
                        println!(
                            "Pending SAS pair: device='{}' sas={} pair_id={}",
                            view.device_name,
                            view.sas.as_deref().unwrap_or("(awaiting reveal)"),
                            view.pair_id
                        );
                    }
                }
                "approve-text" => {
                    let pending = rt_cmd.list_pending_text_bindings();
                    if let Some(first) = pending.first() {
                        match rt_cmd.approve_text_binding(&first.binding_id, Some(0)) {
                            Ok(b) => println!(
                                "Approved TextHelper binding {} for '{}'",
                                b.id, first.device_name
                            ),
                            Err(e) => eprintln!("approve-text error: {e}"),
                        }
                    } else {
                        println!("No pending TextHelper binding requests.");
                    }
                }
                "deny-text" => {
                    let pending = rt_cmd.list_pending_text_bindings();
                    if let Some(first) = pending.first() {
                        let _ = rt_cmd.deny_text_binding(&first.binding_id);
                        println!("Denied TextHelper binding for '{}'", first.device_name);
                    } else {
                        println!("No pending TextHelper binding requests.");
                    }
                }
                "" => {}
                other => println!(
                    "Unknown command '{other}'. Try: pair, approve, deny, approve-text, deny-text, status"
                ),
            }
        }
    });

    tokio::signal::ctrl_c().await?;
    println!("\nShutting down RD Agent Hub...");
    if let Some(adv) = mdns {
        adv.stop();
    }
    server.shutdown().await;
    rt.close_all_sessions().await;
    Ok(())
}
