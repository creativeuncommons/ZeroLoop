use std::io::{self, BufRead, Write};
use std::path::PathBuf;
use std::process;
use serde_json::{json, Value};
use zeroloop::journal::{canonical_json, decode_meta_value, EventJournal};
use zeroloop::pruning::{prune_journals, StorageConfig};
use zeroloop::state::LoopState;
use zeroloop::DurableLoop;

fn print_help() {
    println!(
        "ZeroLoop (Rust Native): Ultra-lean, crash-proof durable agent state machine.\n\n\
         USAGE:\n    \
             zeroloop [FLAGS] [OPTIONS]\n\n\
         FLAGS:\n    \
             -l, --list            List all active, paused, and completed loops\n    \
             -p, --prune           Trigger FIFO storage pruning against configured MB ceilings\n        \
                 --print-config    Print pure JSON MCP client configuration\n        \
                 --serve-mcp       Start JSON-RPC 2.0 stdio MCP server\n    \
             -h, --help            Print help information\n\n\
         OPTIONS:\n    \
             -i, --inspect <ID>    Read-only inspection of a loop DAG and events\n    \
             -v, --verify <ID>     Read-only cryptographic audit of event journal integrity\n    \
             -r, --resume <ID>     Resume a PAUSED loop\n        \
                 --approval <JSON> JSON object approval payload for resuming a PAUSED loop\n        \
                 --storage-dir <DIR> Custom journal storage directory"
    );
}

fn list_loops(storage_dir: &std::path::Path) -> std::io::Result<Vec<(String, String, String, String, f64, f64, String)>> {
    if !storage_dir.exists() {
        return Ok(Vec::new());
    }

    let mut entries = Vec::new();
    for entry in std::fs::read_dir(storage_dir)? {
        let entry = entry?;
        let path = entry.path();
        if path.extension().and_then(|s| s.to_str()) != Some("db") {
            continue;
        }

        if let Ok(journal) = EventJournal::open_read_only(&path) {
            let loop_id = journal
                .get_meta("loop_id")
                .ok()
                .flatten()
                .unwrap_or_else(|| path.file_stem().unwrap().to_string_lossy().to_string());
            let state = journal
                .get_meta("state")
                .ok()
                .flatten()
                .unwrap_or_else(|| "PENDING".to_string());
            let task_name = journal
                .get_meta("task_name")
                .ok()
                .flatten()
                .unwrap_or_else(|| "unnamed".to_string());
            let steps = journal
                .get_meta("current_step_idx")
                .ok()
                .flatten()
                .unwrap_or_else(|| "0".to_string());
            let cost: f64 = journal
                .get_meta("total_cost_usd")
                .ok()
                .flatten()
                .and_then(|v| v.parse().ok())
                .unwrap_or(0.0);
            let active_s: f64 = journal
                .get_meta("active_duration_s")
                .ok()
                .flatten()
                .and_then(|v| v.parse().ok())
                .unwrap_or(0.0);
            let pause_reason = journal
                .get_meta("pause_reason")
                .ok()
                .flatten()
                .map(|s| decode_meta_value(&s))
                .unwrap_or_default();

            entries.push((loop_id, state, task_name, steps, cost, active_s, pause_reason));
        }
    }

    Ok(entries)
}

fn print_list(storage_dir: &std::path::Path) -> std::io::Result<()> {
    let entries = list_loops(storage_dir)?;
    if entries.is_empty() {
        println!("📂 No ZeroLoop sessions found in journal storage ({:?}).", storage_dir);
        return Ok(());
    }

    println!("⚡ ZeroLoop Durable Execution Registry (Rust Core):");
    println!("{}", "=".repeat(105));
    println!(
        "{:<18} | {:<11} | {:<6} | {:<9} | {:<8} | {}",
        "LOOP ID", "STATE", "STEPS", "COST ($)", "ACTIVE", "TASK / NOTE"
    );
    println!("{}", "-".repeat(105));

    for (lid, state, task, steps, cost, active_s, pause_reason) in entries {
        let state_badge = match state.as_str() {
            "RUNNING" => "🔵 RUNNING",
            "PAUSED" => "⏸️  PAUSED",
            "COMPLETED" => "✅ DONE",
            "FAILED" => "❌ FAILED",
            _ => "⚪ PENDING",
        };

        let mut note = task;
        if state == "PAUSED" && !pause_reason.is_empty() {
            note = format!("{} (Paused: {})", note, pause_reason);
        }

        let act_str = format!("{:.2}s", active_s);
        let cost_str = format!("${:.4}", cost);
        println!(
            "{:<18} | {:<11} | {:<6} | {:<9} | {:<8} | {}",
            lid, state_badge, steps, cost_str, act_str, note
        );
    }
    println!("{}", "=".repeat(105));
    Ok(())
}

fn inspect_loop(loop_id: &str, storage_dir: &std::path::Path) -> Result<(), Box<dyn std::error::Error>> {
    let loop_inst = DurableLoop::load_read_only(loop_id, Some(storage_dir))?;
    let events = loop_inst.journal.get_events(None)?;
    let (is_valid, total_events, status_msg) = loop_inst.journal.verify_chain()?;

    println!("\n🔍 ZeroLoop Inspection Graph: [{}]", loop_inst.loop_id);
    println!("{}", "=".repeat(80));
    println!("• Task Name:       {}", loop_inst.task_name);
    println!("• State:           {}", loop_inst.state.as_str());
    println!("• Total Steps:     {} ({} completed)", loop_inst.step_idx, loop_inst.completed_steps);
    println!(
        "• Duplicates Sunk: {} duplicate calls prevented via Idempotency Gate",
        loop_inst.duplicate_tool_calls_prevented
    );
    println!("• Crash Recoveries:{}", loop_inst.crash_recoveries);
    println!("• Total Cost:      ${:.4}", loop_inst.total_cost_usd);
    println!(
        "• Journal Chain:   {} ({} events)",
        if is_valid { format!("✅ {}", status_msg) } else { format!("❌ {}", status_msg) },
        total_events
    );
    println!("{}", "-".repeat(80));
    println!("🌲 Execution Event Ledger (Chronological DAG):");

    for ev in events {
        let ts: String = ev
            .timestamp_iso
            .split('T')
            .nth(1)
            .unwrap_or(&ev.timestamp_iso)
            .chars()
            .take(8)
            .collect();
        let p_str = canonical_json(&ev.payload);
        let char_count = p_str.chars().count();
        let p_trunc = if char_count > 60 {
            let prefix: String = p_str.chars().take(60).collect();
            format!("{}...", prefix)
        } else {
            p_str
        };
        println!(
            "  [{}] #{:<3} Step {:<2} | {:<18} | {}",
            ts, ev.event_id, ev.step_idx, ev.event_type, p_trunc
        );
    }
    println!("{}\n", "=".repeat(80));
    Ok(())
}

fn print_claude_desktop_config(storage_dir: &std::path::Path) {
    let exe = std::env::current_exe()
        .map(|p| p.to_string_lossy().to_string())
        .unwrap_or_else(|_| "zeroloop".to_string());
    let s_dir = storage_dir.to_string_lossy().to_string();
    let cfg = StorageConfig {
        storage_dir: storage_dir.to_path_buf(),
        ..StorageConfig::default()
    };
    let config = json!({
        "mcpServers": {
            "zeroloop": {
                "command": exe,
                "args": ["--serve-mcp", "--storage-dir", s_dir],
                "env": {
                    "ZEROLOOP_STORAGE_DIR": cfg.storage_dir.to_string_lossy().to_string(),
                    "ZEROLOOP_MAX_STORAGE_MB": cfg.max_storage_mb.to_string(),
                    "ZEROLOOP_RETENTION_DAYS": cfg.retention_days.to_string(),
                    "ZEROLOOP_MIN_DISK_FREE_GB": cfg.min_disk_free_gb.to_string()
                }
            }
        }
    });
    println!("{}", serde_json::to_string_pretty(&config).unwrap());
}

fn serve_mcp_stdio(storage_dir: &std::path::Path) {
    let stdin = io::stdin();
    let mut stdout = io::stdout();
    let tools = json!([
        {
            "name": "zeroloop_list",
            "description": "List ZeroLoop durable journals in storage_dir.",
            "inputSchema": {"type": "object", "properties": {"storage_dir": {"type": "string"}}}
        },
        {
            "name": "zeroloop_inspect",
            "description": "Read-only summary of a ZeroLoop journal.",
            "inputSchema": {
                "type": "object",
                "properties": {"loop_id": {"type": "string"}, "storage_dir": {"type": "string"}},
                "required": ["loop_id"]
            }
        },
        {
            "name": "zeroloop_verify",
            "description": "Read-only cryptographic chain audit of a ZeroLoop journal.",
            "inputSchema": {
                "type": "object",
                "properties": {"loop_id": {"type": "string"}, "storage_dir": {"type": "string"}},
                "required": ["loop_id"]
            }
        },
        {
            "name": "zeroloop_prune",
            "description": "Prune COMPLETED/FAILED journals under configured ceilings.",
            "inputSchema": {"type": "object", "properties": {"storage_dir": {"type": "string"}}}
        }
    ]);

    for line_res in stdin.lock().lines() {
        let line = match line_res {
            Ok(l) => l,
            Err(_) => break,
        };
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let req: Value = match serde_json::from_str(trimmed) {
            Ok(v) => v,
            Err(_) => continue,
        };
        let req_id = req.get("id").cloned();
        let method = req.get("method").and_then(|v| v.as_str()).unwrap_or("");
        if method == "notifications/initialized" {
            continue;
        }
        let params = req.get("params").cloned().unwrap_or_else(|| json!({}));

        let resp_val = match method {
            "initialize" => Some(json!({
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "protocolVersion": "2024-11-05",
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "zeroloop-rs", "version": "0.1.0"}
                }
            })),
            "ping" => req_id.map(|id| json!({"jsonrpc": "2.0", "id": id, "result": {}})),
            "tools/list" => req_id.map(|id| json!({"jsonrpc": "2.0", "id": id, "result": {"tools": tools}})),
            "tools/call" => req_id.map(|id| {
                let tname = params.get("name").and_then(|v| v.as_str()).unwrap_or("");
                let targs = params.get("arguments").cloned().unwrap_or_else(|| json!({}));
                let eff_dir = targs
                    .get("storage_dir")
                    .and_then(|v| v.as_str())
                    .map(PathBuf::from)
                    .unwrap_or_else(|| storage_dir.to_path_buf());
                match tname {
                    "zeroloop_list" => {
                        let items: Vec<Value> = list_loops(&eff_dir)
                            .unwrap_or_default()
                            .into_iter()
                            .map(|(lid, st, task, steps, cost, act, _)| {
                                json!({"loop_id": lid, "state": st, "task_name": task, "steps": steps, "cost_usd": cost, "active_s": act})
                            })
                            .collect();
                        json!({"jsonrpc": "2.0", "id": id, "result": {"content": [{"type": "text", "text": json!({"loops": items}).to_string()}]}})
                    }
                    "zeroloop_inspect" | "zeroloop_verify" => {
                        let lid = targs.get("loop_id").and_then(|v| v.as_str()).unwrap_or("");
                        match DurableLoop::load_read_only(lid, Some(&eff_dir)) {
                            Ok(lp) => match lp.journal.verify_chain() {
                                Ok((valid, count, msg)) => {
                                    let payload = json!({"loop_id": lp.loop_id, "state": lp.state.as_str(), "valid": valid, "count": count, "message": msg});
                                    json!({"jsonrpc": "2.0", "id": id, "result": {"content": [{"type": "text", "text": payload.to_string()}]}})
                                }
                                Err(e) => json!({"jsonrpc": "2.0", "id": id, "error": {"code": -32603, "message": e.to_string()}}),
                            },
                            Err(e) => json!({"jsonrpc": "2.0", "id": id, "error": {"code": -32602, "message": e.to_string()}}),
                        }
                    }
                    "zeroloop_prune" => {
                        let cfg = StorageConfig { storage_dir: eff_dir, ..StorageConfig::default() };
                        match prune_journals(&cfg) {
                            Ok(rep) => json!({"jsonrpc": "2.0", "id": id, "result": {"content": [{"type": "text", "text": serde_json::to_string(&rep).unwrap_or_default()}]}}),
                            Err(e) => json!({"jsonrpc": "2.0", "id": id, "error": {"code": -32603, "message": e.to_string()}}),
                        }
                    }
                    _ => json!({"jsonrpc": "2.0", "id": id, "error": {"code": -32601, "message": format!("Unknown tool {}", tname)}}),
                }
            }),
            _ => req_id.map(|id| json!({"jsonrpc": "2.0", "id": id, "error": {"code": -32601, "message": format!("Method not found: {}", method)}})),
        };

        if let Some(v) = resp_val {
            let _ = writeln!(stdout, "{}", v);
            let _ = stdout.flush();
        }
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    if args.len() < 2 {
        print_help();
        return Ok(());
    }

    let mut storage_dir = StorageConfig::default().storage_dir;
    let mut i = 1;
    let mut action: Option<String> = None;
    let mut target_id: Option<String> = None;
    let mut approval_json: Option<String> = None;

    while i < args.len() {
        match args[i].as_str() {
            "-h" | "--help" => {
                print_help();
                return Ok(());
            }
            "-l" | "--list" => {
                action = Some("list".to_string());
            }
            "-p" | "--prune" => {
                action = Some("prune".to_string());
            }
            "--print-config" => {
                action = Some("print-config".to_string());
            }
            "--serve-mcp" => {
                action = Some("serve-mcp".to_string());
            }
            "-i" | "--inspect" | "-v" | "--verify" | "-r" | "--resume" => {
                let flag = args[i].as_str();
                if i + 1 >= args.len() || args[i + 1].starts_with('-') {
                    eprintln!("Error: {} requires a loop ID argument.", flag);
                    process::exit(2);
                }
                i += 1;
                target_id = Some(args[i].clone());
                action = Some(match flag {
                    "-i" | "--inspect" => "inspect",
                    "-v" | "--verify" => "verify",
                    _ => "resume",
                }.to_string());
            }
            "--approval" => {
                if i + 1 >= args.len() {
                    eprintln!("Error: --approval requires a JSON object string.");
                    process::exit(2);
                }
                i += 1;
                approval_json = Some(args[i].clone());
            }
            "--storage-dir" => {
                if i + 1 >= args.len() {
                    eprintln!("Error: --storage-dir requires a directory path.");
                    process::exit(2);
                }
                i += 1;
                storage_dir = PathBuf::from(&args[i]);
            }
            unknown => {
                eprintln!("Unknown argument: {}", unknown);
                print_help();
                process::exit(2);
            }
        }
        i += 1;
    }

    match action.as_deref() {
        Some("serve-mcp") => {
            serve_mcp_stdio(&storage_dir);
        }
        Some("list") => {
            print_list(&storage_dir)?;
        }
        Some("inspect") => {
            let id = target_id.as_deref().unwrap_or("");
            if let Err(e) = inspect_loop(id, &storage_dir) {
                eprintln!(
                    "Error inspecting loop '{}' in {:?}: {}. Try: zeroloop --list --storage-dir {:?}",
                    id, storage_dir, e, storage_dir
                );
                process::exit(1);
            }
        }
        Some("verify") => {
            let id = target_id.as_deref().unwrap_or("");
            match DurableLoop::load_read_only(id, Some(&storage_dir)) {
                Ok(loop_inst) => {
                    let (valid, count, msg) = loop_inst.journal.verify_chain()?;
                    if valid {
                        println!("✅ Cryptographic Integrity VERIFIED: {}/{} events strictly chained.", count, count);
                    } else {
                        println!("❌ Cryptographic Integrity COMPROMISED: {}", msg);
                        process::exit(1);
                    }
                }
                Err(e) => {
                    eprintln!(
                        "Error verifying loop '{}' in {:?}: {}. Try: zeroloop --list --storage-dir {:?}",
                        id, storage_dir, e, storage_dir
                    );
                    process::exit(1);
                }
            }
        }
        Some("resume") => {
            let id = target_id.as_deref().unwrap_or("");
            let payload: Value = if let Some(ref raw) = approval_json {
                let parsed: Value = match serde_json::from_str(raw) {
                    Ok(v) => v,
                    Err(e) => {
                        eprintln!("Error: Invalid JSON in --approval payload: {}", e);
                        process::exit(2);
                    }
                };
                if !parsed.is_object() {
                    eprintln!("Error: --approval must decode to a JSON object.");
                    process::exit(2);
                }
                parsed
            } else {
                json!({"approved": true})
            };

            let ro_loop = match DurableLoop::load_read_only(id, Some(&storage_dir)) {
                Ok(l) => l,
                Err(e) => {
                    eprintln!(
                        "Error finding loop '{}' in {:?}: {}. Try: zeroloop --list --storage-dir {:?}",
                        id, storage_dir, e, storage_dir
                    );
                    process::exit(1);
                }
            };
            if ro_loop.state != LoopState::Paused {
                eprintln!(
                    "Error: Cannot resume loop [{}] in state {}; must be PAUSED.",
                    ro_loop.loop_id,
                    ro_loop.state.as_str()
                );
                process::exit(1);
            }
            drop(ro_loop);

            let key_count = payload.as_object().map(|m| m.len()).unwrap_or(0);
            let mut loop_inst = DurableLoop::load(id, Some(&storage_dir))?;
            loop_inst.resume(Some(&payload))?;
            println!(
                "✅ Loop [{}] resumed (PAUSED -> {}, approval_keys={}).",
                loop_inst.loop_id,
                loop_inst.state.as_str(),
                key_count
            );
        }
        Some("prune") => {
            let cfg = StorageConfig {
                storage_dir,
                ..StorageConfig::default()
            };
            let rep = prune_journals(&cfg)?;
            println!(
                "🧹 Storage Pruning Report: {} journals pruned, {:.2} MB reclaimed. {} journals remaining.",
                rep.pruned_count, rep.reclaimed_mb, rep.remaining_journals
            );
        }
        Some("print-config") => {
            print_claude_desktop_config(&storage_dir);
        }
        _ => {
            print_help();
            process::exit(2);
        }
    }

    Ok(())
}
