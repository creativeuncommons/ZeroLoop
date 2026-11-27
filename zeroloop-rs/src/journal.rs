use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use chrono::{DateTime, SecondsFormat, Utc};
use rusqlite::{params, Connection, OpenFlags, Result};
use serde_json::Value;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::state::{LoopEvent, GENESIS_HASH};

pub const CURRENT_HASH_VERSION: i64 = 2;
pub const MAX_PAYLOAD_BYTES: usize = 1_048_576;
pub const MAX_READ_BYTES: usize = 32 * 1024 * 1024;

pub fn canonical_json(val: &Value) -> String {
    match val {
        Value::Object(map) => {
            let mut entries: Vec<(&String, &Value)> = map.iter().collect();
            entries.sort_by_key(|&(k, _)| k);
            let mut s = String::from("{");
            for (i, (k, v)) in entries.iter().enumerate() {
                if i > 0 {
                    s.push(',');
                }
                let key_json = serde_json::to_string(k).unwrap_or_else(|_| "\"\"".to_string());
                s.push_str(&key_json);
                s.push(':');
                s.push_str(&canonical_json(v));
            }
            s.push('}');
            s
        }
        Value::Array(arr) => {
            let mut s = String::from("[");
            for (i, item) in arr.iter().enumerate() {
                if i > 0 {
                    s.push(',');
                }
                s.push_str(&canonical_json(item));
            }
            s.push(']');
            s
        }
        other => serde_json::to_string(other).unwrap_or_else(|_| "null".to_string()),
    }
}

pub fn compute_idempotency_key(step_idx: u32, tool_name: &str, inputs: &Value) -> String {
    let payload = format!("{}:{}:{}", step_idx, tool_name, canonical_json(inputs));
    let mut hasher = Sha256::new();
    hasher.update(payload.as_bytes());
    format!("{:x}", hasher.finalize())
}

pub fn decode_meta_value(raw: &str) -> String {
    if raw.starts_with('"') {
        if let Ok(decoded) = serde_json::from_str::<String>(raw) {
            return decoded;
        }
    }
    raw.to_string()
}

pub struct EventJournal {
    pub db_path: PathBuf,
    pub read_only: bool,
    conn: Connection,
}

impl EventJournal {
    pub fn open<P: AsRef<Path>>(path: P) -> Result<Self> {
        let db_path = path.as_ref().to_path_buf();
        if let Some(parent) = db_path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }

        let conn = Connection::open(&db_path)?;
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = NORMAL;
             PRAGMA busy_timeout = 5000;
             PRAGMA foreign_keys = ON;",
        )?;

        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS meta (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS events (
                event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                event_uuid TEXT NOT NULL UNIQUE,
                timestamp_ns INTEGER NOT NULL,
                timestamp_iso TEXT NOT NULL,
                event_type TEXT NOT NULL,
                step_idx INTEGER NOT NULL DEFAULT 0,
                payload_json TEXT NOT NULL,
                prev_event_hash TEXT NOT NULL,
                event_hash TEXT NOT NULL
            );

            CREATE INDEX IF NOT EXISTS idx_events_step ON events (step_idx);
            CREATE INDEX IF NOT EXISTS idx_events_type ON events (event_type);

            CREATE TABLE IF NOT EXISTS idempotency_index (
                idempotency_key TEXT PRIMARY KEY,
                tool_name TEXT NOT NULL,
                step_idx INTEGER NOT NULL,
                input_hash TEXT NOT NULL,
                output_json TEXT NOT NULL,
                executed_at_iso TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'COMMITTED'
            );

            CREATE TABLE IF NOT EXISTS step_checkpoints (
                step_idx INTEGER PRIMARY KEY,
                context_json TEXT NOT NULL,
                step_name TEXT,
                timestamp_iso TEXT NOT NULL
            );",
        )?;

        let mut has_status = false;
        {
            let mut stmt = conn.prepare("PRAGMA table_info(idempotency_index);")?;
            let mut rows = stmt.query([])?;
            while let Some(row) = rows.next()? {
                let col_name: String = row.get(1)?;
                if col_name == "status" {
                    has_status = true;
                    break;
                }
            }
        }
        if !has_status {
            conn.execute(
                "ALTER TABLE idempotency_index ADD COLUMN status TEXT NOT NULL DEFAULT 'COMMITTED';",
                [],
            )?;
        }

        Ok(Self {
            db_path,
            read_only: false,
            conn,
        })
    }

    pub fn open_read_only<P: AsRef<Path>>(path: P) -> std::result::Result<Self, Box<dyn std::error::Error>> {
        let db_path = path.as_ref().to_path_buf();
        if !db_path.exists() {
            return Err(format!("ZeroLoop journal not found: {:?}", db_path).into());
        }
        let conn = Connection::open_with_flags(&db_path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        conn.execute_batch(
            "PRAGMA query_only = ON;
             PRAGMA busy_timeout = 5000;",
        )?;
        let table_count: i64 = conn.query_row(
            "SELECT count(*) FROM sqlite_master WHERE type='table' AND name IN ('meta', 'events');",
            [],
            |row| row.get(0),
        )?;
        if table_count < 2 {
            return Err(format!("File {:?} is not a valid ZeroLoop journal", db_path).into());
        }
        Ok(Self {
            db_path,
            read_only: true,
            conn,
        })
    }

    pub fn begin_immediate(&self) -> Result<()> {
        self.conn.execute_batch("BEGIN IMMEDIATE;")
    }

    pub fn commit(&self) -> Result<()> {
        self.conn.execute_batch("COMMIT;")
    }

    pub fn rollback(&self) -> Result<()> {
        self.conn.execute_batch("ROLLBACK;")
    }

    pub fn set_meta(&self, key: &str, value: &str) -> Result<()> {
        let encoded = serde_json::to_string(value).unwrap_or_else(|_| value.to_string());
        self.conn.execute(
            "INSERT INTO meta (key, value) VALUES (?1, ?2)
             ON CONFLICT(key) DO UPDATE SET value=excluded.value;",
            params![key, encoded],
        )?;
        Ok(())
    }

    pub fn set_meta_raw_json(&self, key: &str, raw_json: &str) -> Result<()> {
        self.conn.execute(
            "INSERT INTO meta (key, value) VALUES (?1, ?2)
             ON CONFLICT(key) DO UPDATE SET value=excluded.value;",
            params![key, raw_json],
        )?;
        Ok(())
    }

    pub fn get_meta(&self, key: &str) -> Result<Option<String>> {
        let mut stmt = self.conn.prepare("SELECT value FROM meta WHERE key=?1;")?;
        let mut rows = stmt.query(params![key])?;
        if let Some(row) = rows.next()? {
            let val: String = row.get(0)?;
            Ok(Some(decode_meta_value(&val)))
        } else {
            Ok(None)
        }
    }

    fn hash_version(&self) -> i64 {
        self.get_meta("hash_version")
            .ok()
            .flatten()
            .and_then(|v| v.parse::<i64>().ok())
            .unwrap_or(1)
    }

    pub fn record_event(&self, event_type: &str, payload: &Value, step_idx: u32) -> Result<LoopEvent> {
        let ev_uuid = format!("ev_{}", Uuid::new_v4().simple());
        let now = Utc::now();
        let now_ns = now.timestamp_nanos_opt().unwrap_or(0);
        let now_iso = now.to_rfc3339_opts(SecondsFormat::Micros, false);
        let payload_str = canonical_json(payload);
        let hv = self.hash_version();

        let mut stmt = self
            .conn
            .prepare("SELECT event_id, event_hash FROM events ORDER BY event_id DESC LIMIT 1;")?;
        let mut rows = stmt.query([])?;
        let (prev_id, prev_hash) = if let Some(row) = rows.next()? {
            let pid: i64 = row.get(0)?;
            let phash: String = row.get(1)?;
            (pid, phash)
        } else {
            (0, GENESIS_HASH.to_string())
        };

        let next_id = prev_id + 1;
        let hash_input = if hv >= 2 {
            format!(
                "v2:{}:{}:{}:{}:{}:{}:{}:{}",
                prev_hash, next_id, ev_uuid, event_type, step_idx, payload_str, now_ns, now_iso
            )
        } else {
            format!(
                "{}:{}:{}:{}:{}:{}",
                prev_hash, next_id, event_type, step_idx, payload_str, now_ns
            )
        };
        let mut hasher = Sha256::new();
        hasher.update(hash_input.as_bytes());
        let event_hash = format!("{:x}", hasher.finalize());

        self.conn.execute(
            "INSERT INTO events (
                event_uuid, timestamp_ns, timestamp_iso, event_type,
                step_idx, payload_json, prev_event_hash, event_hash
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8);",
            params![
                ev_uuid,
                now_ns,
                now_iso,
                event_type,
                step_idx,
                payload_str,
                prev_hash,
                event_hash
            ],
        )?;

        Ok(LoopEvent {
            event_id: next_id,
            event_uuid: ev_uuid,
            timestamp_ns: now_ns,
            timestamp_iso: now_iso,
            event_type: event_type.to_string(),
            step_idx,
            payload: payload.clone(),
            prev_event_hash: prev_hash,
            event_hash,
        })
    }

    pub fn get_idempotent_record(&self, idempotency_key: &str) -> Result<Option<(String, Value)>> {
        let mut stmt = self
            .conn
            .prepare("SELECT status, output_json FROM idempotency_index WHERE idempotency_key=?1;")?;
        let mut rows = stmt.query(params![idempotency_key])?;
        if let Some(row) = rows.next()? {
            let status: Option<String> = row.get(0)?;
            let out_str: String = row.get(1)?;
            let val: Value = serde_json::from_str(&out_str).unwrap_or(Value::String(out_str));
            Ok(Some((status.unwrap_or_else(|| "COMMITTED".to_string()), val)))
        } else {
            Ok(None)
        }
    }

    pub fn claim_idempotent_invocation(
        &self,
        idempotency_key: &str,
        tool_name: &str,
        step_idx: u32,
        inputs: &Value,
    ) -> Result<(String, Option<Value>)> {
        let mut stmt = self
            .conn
            .prepare("SELECT status, output_json FROM idempotency_index WHERE idempotency_key=?1;")?;
        let mut rows = stmt.query(params![idempotency_key])?;
        if let Some(row) = rows.next()? {
            let status: Option<String> = row.get(0)?;
            let out_str: String = row.get(1)?;
            let val: Value = serde_json::from_str(&out_str).unwrap_or(Value::String(out_str));
            return Ok((status.unwrap_or_else(|| "COMMITTED".to_string()), Some(val)));
        }
        drop(rows);
        drop(stmt);

        let mut hasher = Sha256::new();
        hasher.update(canonical_json(inputs).as_bytes());
        let input_hash = format!("{:x}", hasher.finalize());
        let now_iso = Utc::now().to_rfc3339_opts(SecondsFormat::Micros, false);

        self.conn.execute(
            "INSERT INTO idempotency_index (
                idempotency_key, tool_name, step_idx, input_hash, output_json, executed_at_iso, status
             ) VALUES (?1, ?2, ?3, ?4, 'null', ?5, 'CLAIMED');",
            params![idempotency_key, tool_name, step_idx, input_hash, now_iso],
        )?;
        Ok(("NEW".to_string(), None))
    }

    pub fn mark_idempotent_status(
        &self,
        idempotency_key: &str,
        status: &str,
        output: &Value,
    ) -> Result<()> {
        let output_str = canonical_json(output);
        let now_iso = Utc::now().to_rfc3339_opts(SecondsFormat::Micros, false);
        self.conn.execute(
            "UPDATE idempotency_index
             SET status=?1, output_json=?2, executed_at_iso=?3
             WHERE idempotency_key=?4;",
            params![status, output_str, now_iso, idempotency_key],
        )?;
        Ok(())
    }

    pub fn clear_idempotent_claim(&self, idempotency_key: &str) -> Result<bool> {
        let changed = self.conn.execute(
            "DELETE FROM idempotency_index WHERE idempotency_key=?1;",
            params![idempotency_key],
        )?;
        Ok(changed > 0)
    }

    pub fn get_idempotent_result(&self, idempotency_key: &str) -> Result<Option<Value>> {
        let mut stmt = self
            .conn
            .prepare("SELECT output_json FROM idempotency_index WHERE idempotency_key=?1 AND status='COMMITTED';")?;
        let mut rows = stmt.query(params![idempotency_key])?;
        if let Some(row) = rows.next()? {
            let out_str: String = row.get(0)?;
            let val: Value = serde_json::from_str(&out_str).unwrap_or(Value::String(out_str));
            Ok(Some(val))
        } else {
            Ok(None)
        }
    }

    pub fn store_idempotent_result(
        &self,
        idempotency_key: &str,
        tool_name: &str,
        step_idx: u32,
        inputs: &Value,
        output: &Value,
    ) -> Result<()> {
        let mut hasher = Sha256::new();
        hasher.update(canonical_json(inputs).as_bytes());
        let input_hash = format!("{:x}", hasher.finalize());
        let output_str = canonical_json(output);
        let now_iso = Utc::now().to_rfc3339_opts(SecondsFormat::Micros, false);

        self.conn.execute(
            "INSERT INTO idempotency_index (
                idempotency_key, tool_name, step_idx, input_hash, output_json, executed_at_iso, status
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'COMMITTED')
            ON CONFLICT(idempotency_key) DO UPDATE SET output_json=excluded.output_json, status='COMMITTED', executed_at_iso=excluded.executed_at_iso;",
            params![
                idempotency_key,
                tool_name,
                step_idx,
                input_hash,
                output_str,
                now_iso
            ],
        )?;
        Ok(())
    }

    pub fn get_step_history(&self) -> Result<(Option<Value>, BTreeMap<u32, (String, bool)>)> {
        let mut stmt = self.conn.prepare(
            "SELECT event_type, step_idx, payload_json FROM events
             WHERE event_type IN ('LOOP_INIT', 'STEP_START', 'STEP_COMPLETE')
             ORDER BY event_id ASC;",
        )?;
        let mut rows = stmt.query([])?;
        let mut init_ctx: Option<Value> = None;
        let mut steps: BTreeMap<u32, (String, bool)> = BTreeMap::new();
        while let Some(row) = rows.next()? {
            let etype: String = row.get(0)?;
            let sidx: u32 = row.get(1)?;
            let p_str: String = row.get(2)?;
            let pl: Value = serde_json::from_str(&p_str).unwrap_or(Value::Null);
            if etype == "LOOP_INIT" {
                if let Some(ic) = pl.get("initial_context") {
                    if ic.is_object() {
                        init_ctx = Some(ic.clone());
                    }
                }
            } else if etype == "STEP_START" && sidx > 0 {
                let sname = pl
                    .get("step_name")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string())
                    .unwrap_or_else(|| format!("step_{}", sidx));
                steps.insert(sidx, (sname, false));
            } else if etype == "STEP_COMPLETE" && sidx > 0 {
                let sname = pl
                    .get("step_name")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string())
                    .unwrap_or_else(|| format!("step_{}", sidx));
                let entry = steps.entry(sidx).or_insert((sname, true));
                entry.1 = true;
            }
        }
        Ok((init_ctx, steps))
    }

    pub fn save_checkpoint(&self, step_idx: u32, context: &Value, step_name: &str) -> Result<()> {
        let ctx_str = canonical_json(context);
        let now_iso = Utc::now().to_rfc3339();
        self.conn.execute(
            "INSERT INTO step_checkpoints (step_idx, context_json, step_name, timestamp_iso)
             VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(step_idx) DO UPDATE SET context_json=excluded.context_json, step_name=excluded.step_name, timestamp_iso=excluded.timestamp_iso;",
            params![step_idx, ctx_str, step_name, now_iso],
        )?;
        self.conn.execute(
            "DELETE FROM step_checkpoints WHERE step_idx NOT IN (
                SELECT step_idx FROM step_checkpoints ORDER BY step_idx DESC LIMIT 50
            );",
            [],
        )?;
        Ok(())
    }

    pub fn get_latest_checkpoint(&self) -> Result<Option<(u32, Value, String)>> {
        let mut stmt = self.conn.prepare(
            "SELECT step_idx, context_json, step_name FROM step_checkpoints ORDER BY step_idx DESC LIMIT 1;",
        )?;
        let mut rows = stmt.query([])?;
        if let Some(row) = rows.next()? {
            let s_idx: u32 = row.get(0)?;
            let ctx_str: String = row.get(1)?;
            let s_name: Option<String> = row.get(2)?;
            let ctx: Value = serde_json::from_str(&ctx_str).unwrap_or(Value::Null);
            Ok(Some((s_idx, ctx, s_name.unwrap_or_default())))
        } else {
            Ok(None)
        }
    }

    pub fn get_events(&self, limit: Option<usize>) -> Result<Vec<LoopEvent>> {
        let sql_limit: i64 = match limit {
            Some(n) => n as i64,
            None => -1,
        };
        let mut stmt = self.conn.prepare(
            "SELECT event_id, event_uuid, timestamp_ns, timestamp_iso, event_type,
                    step_idx, payload_json, prev_event_hash, event_hash
             FROM events ORDER BY event_id ASC LIMIT ?1;",
        )?;
        let mut rows = stmt.query(params![sql_limit])?;
        let mut events = Vec::new();
        let mut total_bytes = 0usize;
        while let Some(row) = rows.next()? {
            let p_json: String = row.get(6)?;
            total_bytes += p_json.len();
            if total_bytes > MAX_READ_BYTES {
                return Err(rusqlite::Error::InvalidParameterName(
                    "Event read exceeded MAX_READ_BYTES ceiling".to_string(),
                ));
            }
            let payload: Value = serde_json::from_str(&p_json).unwrap_or(Value::String(p_json));
            events.push(LoopEvent {
                event_id: row.get(0)?,
                event_uuid: row.get(1)?,
                timestamp_ns: row.get(2)?,
                timestamp_iso: row.get(3)?,
                event_type: row.get(4)?,
                step_idx: row.get(5)?,
                payload,
                prev_event_hash: row.get(7)?,
                event_hash: row.get(8)?,
            });
        }
        Ok(events)
    }

    pub fn verify_chain(&self) -> Result<(bool, usize, String)> {
        let hv = self.hash_version();
        let mut stmt = self.conn.prepare(
            "SELECT event_id, event_uuid, timestamp_ns, timestamp_iso, event_type,
                    step_idx, payload_json, prev_event_hash, event_hash
             FROM events ORDER BY event_id ASC;",
        )?;
        let mut rows = stmt.query([])?;
        let mut count = 0usize;
        let mut expected_prev = GENESIS_HASH.to_string();

        while let Some(row) = rows.next()? {
            count += 1;
            let ev_id: i64 = row.get(0)?;
            let ev_uuid: String = row.get(1)?;
            let ts_ns: i64 = row.get(2)?;
            let ts_iso: String = row.get(3)?;
            let ev_type: String = row.get(4)?;
            let step_idx: u32 = row.get(5)?;
            let payload_str: String = row.get(6)?;
            let prev_hash: String = row.get(7)?;
            let ev_hash: String = row.get(8)?;

            if prev_hash != expected_prev {
                return Ok((
                    false,
                    ev_id as usize,
                    format!("Broken link at event {}: expected prev_hash {}, got {}", ev_id, expected_prev, prev_hash),
                ));
            }

            if hv >= 2 {
                let ts_ok = DateTime::parse_from_rfc3339(&ts_iso)
                    .ok()
                    .map(|dt| dt.timestamp_micros())
                    == Some(ts_ns.div_euclid(1_000));
                if !ts_ok {
                    return Ok((
                        false,
                        ev_id as usize,
                        format!("Mismatched timestamp_iso at event {}", ev_id),
                    ));
                }
            }

            let hash_input = if hv >= 2 {
                format!(
                    "v2:{}:{}:{}:{}:{}:{}:{}:{}",
                    expected_prev, ev_id, ev_uuid, ev_type, step_idx, payload_str, ts_ns, ts_iso
                )
            } else {
                format!(
                    "{}:{}:{}:{}:{}:{}",
                    expected_prev, ev_id, ev_type, step_idx, payload_str, ts_ns
                )
            };
            let mut hasher = Sha256::new();
            hasher.update(hash_input.as_bytes());
            let calc_hash = format!("{:x}", hasher.finalize());

            if calc_hash != ev_hash {
                return Ok((
                    false,
                    ev_id as usize,
                    format!("Tampered event payload at event {}", ev_id),
                ));
            }
            expected_prev = ev_hash;
        }

        if count == 0 {
            return Ok((true, 0, "EMPTY_JOURNAL".to_string()));
        }
        Ok((true, count, "VERIFIED".to_string()))
    }
}
