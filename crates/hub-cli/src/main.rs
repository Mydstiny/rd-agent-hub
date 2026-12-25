use anyhow::{Context, Result, bail};
use hub_core::diagnostics::{
    DiagnosticBundle, StorageStats, build_diagnostic_bundle_read_only,
    compute_storage_stats_read_only,
};
use hub_core::env::capture_login_env;
use hub_core::network::{current_host_os, discover_local_addresses};
use hub_core::paths::write_private_file;
use hub_core::probe::{DoctorHarnessReport, has_gh_cli, probe_harnesses_read_only};
use hub_core::storage::Database;
use hub_core::{
    CompatMatrix, HubConfig, HubPaths, HubRuntime, InstanceLock, MdnsAdvertiser, PkiManager,
    RuntimeTuning, init_logging, query_ipc, start_ipc_server, start_server,
};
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
            eprintln!("Unknown command: '{other}'");
            print_usage();
            bail!("unknown command: {other}");
        }
    }
}

fn print_usage() {
    println!(
        "RD Agent Hub CLI v{}\n\nUsage:\n  hub-cli doctor [--data-dir <dir>] [--json]\n  hub-cli status [--data-dir <dir>] [--json]\n  hub-cli pair   [--data-dir <dir>] [--port <port>]\n  hub-cli serve  [--data-dir <dir>] [--port <port>] [--root <dir>...] [--no-mdns]\n  hub-cli storage [--data-dir <dir>] [--json]\n  hub-cli export-diagnostics <output-path> [--data-dir <dir>]",
        env!("CARGO_PKG_VERSION")
    );
}

fn open_db_read_only_if_exists(paths: &HubPaths) -> Result<Option<Database>> {
    let db_path = paths.db_file();
    if !db_path.exists() {
        return Ok(None);
    }
    Ok(Some(Database::open_read_only(&db_path)?))
}

fn ensure_not_running_for_mutating_cmd(paths: &HubPaths, cmd: &str) -> Result<()> {
    if InstanceLock::is_held(paths) {
        bail!(
            "RD Agent Hub daemon is currently running for {}; refusing mutating command '{}'. Use the running app or stop the daemon first.",
            paths.root().display(),
            cmd
        );
    }
    Ok(())
}

async fn cmd_storage(args: CliArgs) -> Result<()> {
    let paths = resolve_paths(args.data_dir)?;
    let stats: StorageStats = if let Some(val) = query_ipc(&paths, "storage").await? {
        serde_json::from_value(val).context("invalid IPC storage response")?
    } else {
        let cfg = HubConfig::load_read_only(&paths)?;
        let db = open_db_read_only_if_exists(&paths)?;
        compute_storage_stats_read_only(&paths, &cfg, db.as_ref())?
    };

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
    let bundle: DiagnosticBundle =
        if let Some(val) = query_ipc(&paths, "export-diagnostics").await? {
            serde_json::from_value(val).context("invalid IPC diagnostics response")?
        } else {
            let cfg = HubConfig::load_read_only(&paths)?;
            let db = open_db_read_only_if_exists(&paths)?;
            let compat = CompatMatrix::load_default();
            let env = capture_login_env().await;
            let reports = probe_harnesses_read_only(&paths, &cfg, &compat, &env).await;
            build_diagnostic_bundle_read_only(&paths, &cfg, db.as_ref(), reports)?
        };
    let json_bytes = serde_json::to_vec_pretty(&bundle)?;
    write_private_file(std::path::Path::new(out_path), &json_bytes)?;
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
    let report = if let Some(val) = query_ipc(&paths, "doctor").await? {
        val
    } else {
        let cfg = HubConfig::load_read_only(&paths)?;
        let db = open_db_read_only_if_exists(&paths)?;
        let compat = CompatMatrix::load_default();
        let env = capture_login_env().await;
        let reports = probe_harnesses_read_only(&paths, &cfg, &compat, &env).await;
        let (instance, server_name, devices, roots, tables, schema_ver, journal_mode) = match db {
            Some(ref d) => {
                let inst = d
                    .get_meta("instance_id")?
                    .unwrap_or_else(|| "uninitialized".to_string());
                let sname = if inst == "uninitialized" {
                    "-".to_string()
                } else {
                    format!("hub-{inst}.rdhub.internal")
                };
                (
                    inst,
                    sname,
                    d.list_devices()?,
                    d.list_roots()?,
                    d.table_names()?,
                    d.schema_version()?,
                    d.journal_mode()?,
                )
            }
            None => (
                "uninitialized".to_string(),
                "-".to_string(),
                Vec::new(),
                Vec::new(),
                Vec::new(),
                0u32,
                "-".to_string(),
            ),
        };
        let ca_fp = PkiManager::read_ca_fingerprint_b64url_read_only(&paths)
            .unwrap_or_else(|| "-".to_string());

        serde_json::json!({
            "running": false,
            "version": env!("CARGO_PKG_VERSION"),
            "protocol": hub_proto::PROTOCOL_VERSION,
            "instance": instance,
            "serverName": server_name,
            "caFingerprint": ca_fp,
            "dataDir": paths.root().to_string_lossy(),
            "port": cfg.port,
            "os": current_host_os(),
            "ghAvailable": has_gh_cli(&env),
            "addresses": discover_local_addresses(),
            "rootsCount": roots.len(),
            "pairedDevicesCount": devices.iter().filter(|d| !d.revoked).count(),
            "schemaVersion": schema_ver,
            "tableCount": tables.len(),
            "journalMode": journal_mode,
            "harnesses": reports,
        })
    };

    if args.json {
        println!("{}", serde_json::to_string_pretty(&report)?);
    } else {
        println!("RD Agent Hub doctor v{}", env!("CARGO_PKG_VERSION"));
        println!(
            "  Daemon      : {}",
            if report["running"].as_bool().unwrap_or(false) {
                "running (via local IPC)"
            } else {
                "stopped (read-only inspection)"
            }
        );
        println!(
            "  Data dir    : {}",
            report["dataDir"].as_str().unwrap_or("-")
        );
        println!(
            "  Instance ID : {}",
            report["instance"].as_str().unwrap_or("-")
        );
        println!(
            "  Server Name : {}",
            report["serverName"].as_str().unwrap_or("-")
        );
        println!(
            "  CA SHA-256  : {}",
            report["caFingerprint"].as_str().unwrap_or("-")
        );
        println!(
            "  Database    : schema v{} ({} tables, WAL={})",
            report["schemaVersion"].as_u64().unwrap_or(0),
            report["tableCount"].as_u64().unwrap_or(0),
            report["journalMode"].as_str().unwrap_or("-")
        );
        println!(
            "  Paired devs : {}",
            report["pairedDevicesCount"].as_u64().unwrap_or(0)
        );
        println!(
            "  Roots       : {}",
            report["rootsCount"].as_u64().unwrap_or(0)
        );
        println!("  Harnesses   :");
        if let Ok(harnesses) =
            serde_json::from_value::<Vec<DoctorHarnessReport>>(report["harnesses"].clone())
        {
            for h in &harnesses {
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
    }
    Ok(())
}

async fn cmd_status(args: CliArgs) -> Result<()> {
    let paths = resolve_paths(args.data_dir)?;
    let status = if let Some(val) = query_ipc(&paths, "status").await? {
        val
    } else {
        let cfg = HubConfig::load_read_only(&paths)?;
        let db = open_db_read_only_if_exists(&paths)?;
        let (instance, server_name, devices, sessions, roots) = match db {
            Some(ref d) => {
                let inst = d
                    .get_meta("instance_id")?
                    .unwrap_or_else(|| "uninitialized".to_string());
                let sname = if inst == "uninitialized" {
                    "-".to_string()
                } else {
                    format!("hub-{inst}.rdhub.internal")
                };
                (
                    inst,
                    sname,
                    d.list_devices()?,
                    d.list_sessions()?,
                    d.list_roots()?,
                )
            }
            None => (
                "uninitialized".to_string(),
                "-".to_string(),
                Vec::new(),
                Vec::new(),
                Vec::new(),
            ),
        };

        serde_json::json!({
            "running": false,
            "version": env!("CARGO_PKG_VERSION"),
            "protocol": hub_proto::PROTOCOL_VERSION,
            "instance": instance,
            "serverName": server_name,
            "port": cfg.port,
            "paused": cfg.paused,
            "discoveryPairing": cfg.discovery_pairing,
            "activeDevices": devices.iter().filter(|d| !d.revoked).count(),
            "totalDevices": devices.len(),
            "sessions": sessions.len(),
            "roots": roots,
            "addresses": discover_local_addresses(),
        })
    };

    if args.json {
        println!("{}", serde_json::to_string_pretty(&status)?);
    } else {
        println!("RD Agent Hub status v{}", env!("CARGO_PKG_VERSION"));
        println!(
            "  Daemon     : {}",
            if status["running"].as_bool().unwrap_or(false) {
                "running (via local IPC)"
            } else {
                "stopped (read-only inspection)"
            }
        );
        println!(
            "  Instance   : {}",
            status["instance"].as_str().unwrap_or("-")
        );
        println!(
            "  ServerName : {}",
            status["serverName"].as_str().unwrap_or("-")
        );
        println!("  Port       : {}", status["port"].as_u64().unwrap_or(0));
        println!(
            "  Devices    : {} active / {} total",
            status["activeDevices"].as_u64().unwrap_or(0),
            status["totalDevices"].as_u64().unwrap_or(0),
        );
        println!(
            "  Sessions   : {}",
            status["sessions"].as_u64().unwrap_or(0)
        );
        println!(
            "  Roots      : {}",
            status["roots"].as_array().map(|a| a.len()).unwrap_or(0)
        );
    }
    Ok(())
}

async fn cmd_pair(args: CliArgs) -> Result<()> {
    let paths = resolve_paths(args.data_dir)?;
    ensure_not_running_for_mutating_cmd(&paths, "pair")?;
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
    ensure_not_running_for_mutating_cmd(&paths, "serve")?;
    let initial_cfg = HubConfig::load_read_only(&paths).unwrap_or_default();
    let _log_guard = init_logging(&paths, &initial_cfg.log_level);
    let rt = HubRuntime::start(paths.clone(), RuntimeTuning::default()).await?;

    for root in &args.roots {
        let canon = rt.add_root(root)?;
        println!("Allowed root registered: {}", canon.display());
    }

    let port = args.port.unwrap_or_else(|| rt.config.read().unwrap().port);
    let bind_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), port);
    let server = start_server(rt.clone(), bind_addr).await?;
    let actual_port = server.local_addr.port();
    let ipc_server = match start_ipc_server(rt.clone()) {
        Ok(ipc) => Some(ipc),
        Err(e) => {
            eprintln!("Warning: local IPC socket unavailable: {e}");
            None
        }
    };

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
    if let Some(ipc) = ipc_server {
        ipc.shutdown().await;
    }
    server.shutdown().await;
    rt.close_all_sessions().await;
    Ok(())
}
