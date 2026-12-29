use serde_json::{Map, Value};
use std::collections::BTreeMap;
use std::env;
use std::io::{self, BufRead, Read, Write};
use std::process::ExitCode;
use telostate::custodian::{
    AdvanceEpochRequest, ConditionInput, CreateTriadRequest, Custodian, PatchWorkingRequest,
    RecordEvidenceRequest, RewindRequest, TryCloseRequest,
};
use telostate::protocol::{dispatch_compact_op, handle_compact_line, handle_line};
use telostate::store::Store;

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            let _stderr_closed = writeln!(io::stderr(), "telostate: {e}").is_err();
            ExitCode::FAILURE
        }
    }
}

fn run() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = env::args().skip(1).collect();
    let Some(cmd) = args.first().map(String::as_str) else {
        print_usage();
        return Ok(());
    };
    if matches!(cmd, "-h" | "--help" | "help") {
        print_usage();
        return Ok(());
    }

    let root_dir = flag_value(&args, "--root");
    let db_path = flag_value(&args, "--db");
    let store = match (root_dir, db_path) {
        (Some(_), Some(_)) => {
            return Err("specify either --root <dir> or --db <sqlite-path>, not both".into());
        }
        (Some(root), None) => Store::open_root(root)?,
        (None, Some(db)) => Store::open(db)?,
        (None, None) => {
            return Err("missing required --root <dir> or --db <sqlite-path>".into());
        }
    };
    let mut cust = Custodian::new(store);

    match cmd {
        "serve" => {
            let compact = has_flag(&args, "--compact");
            let mut next_id = 0u64;
            let stdin = io::stdin();
            let mut stdout = io::stdout().lock();
            for line in stdin.lock().lines() {
                let line = line?;
                if line.trim().is_empty() {
                    continue;
                }
                let resp = if compact {
                    handle_compact_line(&mut cust, &line, &mut next_id)
                } else {
                    handle_line(&mut cust, &line)
                };
                serde_json::to_writer(&mut stdout, &resp)?;
                stdout.write_all(b"\n")?;
                stdout.flush()?;
            }
        }
        "call" => {
            let op = args
                .get(1)
                .filter(|s| !s.starts_with("--"))
                .ok_or("usage: telostate call <op> (--root <dir> | --db <sqlite-path>) [--id <id>] [--json <payload|->]")?;
            let payload = if let Some(raw) = read_json_flag(&args)? {
                serde_json::from_str::<Value>(&raw)?
            } else {
                let mut map = Map::new();
                if let Some(id) = flag_value(&args, "--id") {
                    match op.as_str() {
                        "get_dialogue" | "delete_dialogue" => {
                            map.insert("dialogue_id".into(), Value::String(id));
                        }
                        "get_entry" => {
                            map.insert("entry_id".into(), Value::String(id));
                        }
                        "get_submission" => {
                            map.insert("submission_id".into(), Value::String(id));
                        }
                        "get_task" => {
                            map.insert("task_id".into(), Value::String(id));
                        }
                        _ => {
                            map.insert("telos_id".into(), Value::String(id));
                        }
                    }
                }
                Value::Object(map)
            };
            println!(
                "{}",
                serde_json::to_string_pretty(&dispatch_compact_op(&mut cust, op, payload)?)?
            );
        }
        "create" => {
            let req: CreateTriadRequest = if let Some(raw) = read_json_flag(&args)? {
                serde_json::from_str(&raw)?
            } else {
                let origin_summary = flag_value(&args, "--origin")
                    .or_else(|| flag_value(&args, "--origin-summary"))
                    .ok_or("missing --origin <summary> (or --json <CreateTriadRequest>)")?;
                let objective = flag_value(&args, "--objective")
                    .ok_or("missing --objective <text> (or --json <CreateTriadRequest>)")?;
                let conditions: Vec<ConditionInput> = flag_values(&args, "--condition")
                    .into_iter()
                    .map(|description| ConditionInput {
                        condition_id: String::new(),
                        description,
                    })
                    .collect();
                if conditions.is_empty() {
                    return Err("missing at least one --condition <description>".into());
                }
                let max_working_slots = flag_value(&args, "--max-slots")
                    .or_else(|| flag_value(&args, "--max-working-slots"))
                    .map(|s| s.parse::<usize>())
                    .transpose()?;
                CreateTriadRequest {
                    telos_id: flag_value(&args, "--id").unwrap_or_default(),
                    origin_summary,
                    baseline_ref: flag_value(&args, "--baseline-ref"),
                    invariants: flag_values(&args, "--invariant"),
                    objective,
                    conditions,
                    initial_focus: flag_value(&args, "--focus"),
                    max_working_slots,
                }
            };
            println!(
                "{}",
                serde_json::to_string_pretty(&cust.create_triad(req)?)?
            );
        }
        "patch" => {
            let req: PatchWorkingRequest = if let Some(raw) = read_json_flag(&args)? {
                serde_json::from_str(&raw)?
            } else {
                let telos_id = flag_value(&args, "--id")
                    .ok_or("missing --id <telos_id> (or --json <PatchWorkingRequest>)")?;
                let clear_blocker = has_flag(&args, "--clear-blocker");
                let set_blocker = match (clear_blocker, flag_value(&args, "--blocker")) {
                    (true, Some(_)) => {
                        return Err("cannot specify both --clear-blocker and --blocker".into());
                    }
                    (true, None) => Some(None),
                    (false, Some(b)) => Some(Some(b)),
                    (false, None) => None,
                };
                let mut put_slots = BTreeMap::new();
                for pair in flag_values(&args, "--set") {
                    let (k, v) = pair
                        .split_once('=')
                        .ok_or_else(|| format!("--set expects key=value, got '{pair}'"))?;
                    put_slots.insert(k.to_owned(), v.to_owned());
                }
                PatchWorkingRequest {
                    telos_id,
                    focus: flag_value(&args, "--focus"),
                    set_blocker,
                    put_slots,
                    drop_slots: flag_values(&args, "--drop"),
                }
            };
            println!(
                "{}",
                serde_json::to_string_pretty(&cust.patch_working(req)?)?
            );
        }
        "evidence" => {
            let req: RecordEvidenceRequest = if let Some(raw) = read_json_flag(&args)? {
                serde_json::from_str(&raw)?
            } else {
                RecordEvidenceRequest {
                    telos_id: flag_value(&args, "--id")
                        .ok_or("missing --id <telos_id> (or --json <RecordEvidenceRequest>)")?,
                    condition_id: flag_value(&args, "--condition")
                        .ok_or("missing --condition <condition_id>")?,
                    evidence_ref: flag_value(&args, "--ref")
                        .ok_or("missing --ref <evidence_ref>")?,
                    evidence_digest: flag_value(&args, "--digest"),
                }
            };
            println!(
                "{}",
                serde_json::to_string_pretty(&cust.record_evidence(req)?)?
            );
        }
        "close" => {
            let req: TryCloseRequest = if let Some(raw) = read_json_flag(&args)? {
                serde_json::from_str(&raw)?
            } else {
                TryCloseRequest {
                    telos_id: flag_value(&args, "--id")
                        .ok_or("missing --id <telos_id> (or --json <TryCloseRequest>)")?,
                    baseline_regressed: has_flag(&args, "--baseline-regressed"),
                }
            };
            println!("{}", serde_json::to_string_pretty(&cust.try_close(req)?)?);
        }
        "rewind" => {
            let req: RewindRequest = if let Some(raw) = read_json_flag(&args)? {
                serde_json::from_str(&raw)?
            } else {
                RewindRequest {
                    telos_id: flag_value(&args, "--id")
                        .ok_or("missing --id <telos_id> (or --json <RewindRequest>)")?,
                    reason: flag_value(&args, "--reason").ok_or("missing --reason <text>")?,
                    clear_condition_evidence: has_flag(&args, "--clear-evidence"),
                }
            };
            println!(
                "{}",
                serde_json::to_string_pretty(&cust.rewind_to_origin(req)?)?
            );
        }
        "advance-epoch" => {
            let req: AdvanceEpochRequest = if let Some(raw) = read_json_flag(&args)? {
                serde_json::from_str(&raw)?
            } else {
                let telos_id = flag_value(&args, "--id")
                    .ok_or("missing --id <telos_id> (or --json <AdvanceEpochRequest>)")?;
                let new_origin_summary = flag_value(&args, "--origin")
                    .or_else(|| flag_value(&args, "--origin-summary"))
                    .ok_or("missing --origin <summary>")?;
                let invariants = flag_values(&args, "--invariant");
                let conds: Vec<ConditionInput> = flag_values(&args, "--condition")
                    .into_iter()
                    .map(|description| ConditionInput {
                        condition_id: String::new(),
                        description,
                    })
                    .collect();
                AdvanceEpochRequest {
                    telos_id,
                    new_origin_summary,
                    new_baseline_ref: flag_value(&args, "--baseline-ref"),
                    new_invariants: (!invariants.is_empty()).then_some(invariants),
                    updated_objective: flag_value(&args, "--objective"),
                    replace_conditions: (!conds.is_empty()).then_some(conds),
                    carry_slot_keys: flag_values(&args, "--carry"),
                }
            };
            println!(
                "{}",
                serde_json::to_string_pretty(&cust.advance_epoch(req)?)?
            );
        }
        "anchor" => {
            let id = flag_value(&args, "--id").ok_or("missing --id <telos_id>")?;
            println!(
                "{}",
                serde_json::to_string_pretty(&cust.export_anchor(&id)?)?
            );
        }
        other => return Err(format!("unknown subcommand: {other}").into()),
    }
    Ok(())
}

fn has_flag(args: &[String], flag: &str) -> bool {
    args.iter().any(|a| a == flag)
}

fn flag_value(args: &[String], flag: &str) -> Option<String> {
    args.windows(2).find(|w| w[0] == flag).map(|w| w[1].clone())
}

fn flag_values(args: &[String], flag: &str) -> Vec<String> {
    args.windows(2)
        .filter(|w| w[0] == flag)
        .map(|w| w[1].clone())
        .collect()
}

fn read_json_flag(args: &[String]) -> Result<Option<String>, Box<dyn std::error::Error>> {
    let Some(raw) = flag_value(args, "--json") else {
        return Ok(None);
    };
    if raw == "-" {
        let mut buf = String::new();
        io::stdin().read_to_string(&mut buf)?;
        Ok(Some(buf))
    } else {
        Ok(Some(raw))
    }
}

fn print_usage() {
    println!(
        "Usage: telostate <serve|call|create|patch|evidence|close|rewind|advance-epoch|anchor> (--root <dir> | --db <sqlite-path>) [flags | --json <payload|->]"
    );
}
