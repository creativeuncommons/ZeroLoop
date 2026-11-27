pub mod journal;
pub mod pruning;
pub mod state;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::{Instant, SystemTime, UNIX_EPOCH};
use serde_json::{json, Value};

pub use journal::{compute_idempotency_key, EventJournal, CURRENT_HASH_VERSION};
pub use pruning::{prune_journals, PruneReport, StorageConfig};
pub use state::{EventType, LoopEvent, LoopReceipt, LoopState};

pub struct DurableLoop {
    pub loop_id: String,
    pub task_name: String,
    pub storage_dir: PathBuf,
    pub journal: EventJournal,
    pub context: Value,
    pub step_idx: u32,
    pub completed_steps: u32,
    pub state: LoopState,
    pub total_cost_usd: f64,
    pub duplicate_tool_calls_prevented: u32,
    pub crash_recoveries: u32,
    pub created_at_ts: f64,
    pub active_duration_s: f64,
    pub paused_duration_s: f64,
    pub read_only: bool,
    current_step_name: String,
    active_step_running: bool,
    persisted_step_idx: u32,
    replay_cursor: Option<u32>,
    replaying_completed_step: bool,
    rehydrated_steps: BTreeMap<u32, (String, bool)>,
}

fn is_transition_allowed(from: LoopState, to: LoopState) -> bool {
    matches!(
        (from, to),
        (LoopState::Pending, LoopState::Running)
            | (LoopState::Pending, LoopState::Failed)
            | (LoopState::Running, LoopState::Paused)
            | (LoopState::Running, LoopState::Completed)
            | (LoopState::Running, LoopState::Failed)
            | (LoopState::Paused, LoopState::Running)
            | (LoopState::Paused, LoopState::Failed)
    )
}

impl DurableLoop {
    pub fn new(
        loop_id: Option<String>,
        task_name: &str,
        storage_dir: Option<PathBuf>,
        initial_context: Option<Value>,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let lid = loop_id.unwrap_or_else(|| format!("loop_{}", uuid::Uuid::new_v4().simple()));
        if lid.is_empty()
            || lid.len() > 64
            || !lid.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        {
            return Err(format!("Invalid loop_id: {}", lid).into());
        }
        let s_dir = storage_dir.unwrap_or_else(|| StorageConfig::default().storage_dir);
        let db_path = s_dir.join(format!("{}.db", lid));

        let journal = EventJournal::open(&db_path)?;
        let mut loop_inst = Self {
            loop_id: lid,
            task_name: task_name.to_string(),
            storage_dir: s_dir,
            journal,
            context: initial_context.unwrap_or(json!({})),
            step_idx: 0,
            completed_steps: 0,
            state: LoopState::Pending,
            total_cost_usd: 0.0,
            duplicate_tool_calls_prevented: 0,
            crash_recoveries: 0,
            created_at_ts: SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs_f64(),
            active_duration_s: 0.0,
            paused_duration_s: 0.0,
            read_only: false,
            current_step_name: String::new(),
            active_step_running: false,
            persisted_step_idx: 0,
            replay_cursor: None,
            replaying_completed_step: false,
            rehydrated_steps: BTreeMap::new(),
        };

        loop_inst.rehydrate_or_init(false)?;
        Ok(loop_inst)
    }

    pub fn load<P: AsRef<Path>>(loop_id: &str, storage_dir: Option<P>) -> Result<Self, Box<dyn std::error::Error>> {
        Self::load_with_mode(loop_id, storage_dir, false)
    }

    pub fn load_read_only<P: AsRef<Path>>(loop_id: &str, storage_dir: Option<P>) -> Result<Self, Box<dyn std::error::Error>> {
        Self::load_with_mode(loop_id, storage_dir, true)
    }

    fn load_with_mode<P: AsRef<Path>>(
        loop_id: &str,
        storage_dir: Option<P>,
        read_only: bool,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        if loop_id.is_empty()
            || loop_id.len() > 64
            || !loop_id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        {
            return Err(format!("Invalid loop_id: {}", loop_id).into());
        }
        let s_dir = storage_dir
            .map(|p| p.as_ref().to_path_buf())
            .unwrap_or_else(|| StorageConfig::default().storage_dir);
        let db_path = s_dir.join(format!("{}.db", loop_id));
        if !db_path.exists() {
            return Err(format!("ZeroLoop journal not found: {:?}", db_path).into());
        }

        let journal = if read_only {
            EventJournal::open_read_only(&db_path)?
        } else {
            EventJournal::open(&db_path)?
        };

        let mut loop_inst = Self {
            loop_id: loop_id.to_string(),
            task_name: "loaded_task".to_string(),
            storage_dir: s_dir,
            journal,
            context: json!({}),
            step_idx: 0,
            completed_steps: 0,
            state: LoopState::Pending,
            total_cost_usd: 0.0,
            duplicate_tool_calls_prevented: 0,
            crash_recoveries: 0,
            created_at_ts: 0.0,
            active_duration_s: 0.0,
            paused_duration_s: 0.0,
            read_only,
            current_step_name: String::new(),
            active_step_running: false,
            persisted_step_idx: 0,
            replay_cursor: None,
            replaying_completed_step: false,
            rehydrated_steps: BTreeMap::new(),
        };

        loop_inst.rehydrate_or_init(read_only)?;
        Ok(loop_inst)
    }

    fn rehydrate_or_init(&mut self, read_only: bool) -> Result<(), Box<dyn std::error::Error>> {
        if read_only {
            let state_str = self
                .journal
                .get_meta("state")?
                .ok_or("ZeroLoop journal missing initialized state")?;
            return self.apply_rehydrated_state(&state_str);
        }

        let t0 = Instant::now();
        self.journal.begin_immediate()?;
        let res = (|| -> Result<(), Box<dyn std::error::Error>> {
            if let Some(state_str) = self.journal.get_meta("state")? {
                self.apply_rehydrated_state(&state_str)?;
                if self.state == LoopState::Running {
                    self.crash_recoveries += 1;
                    self.journal.set_meta("crash_recoveries", &self.crash_recoveries.to_string())?;
                    self.journal.record_event(
                        EventType::StateTransition.as_str(),
                        &json!({
                            "action": "CRASH_RECOVERY",
                            "resumed_at_step": self.step_idx,
                            "rehydration_us": t0.elapsed().as_micros()
                        }),
                        self.step_idx,
                    )?;
                }
            } else {
                self.state = LoopState::Pending;
                self.journal.set_meta("loop_id", &self.loop_id)?;
                self.journal.set_meta("task_name", &self.task_name)?;
                self.journal.set_meta("state", self.state.as_str())?;
                self.journal.set_meta("current_step_idx", "0")?;
                self.journal.set_meta("completed_steps", "0")?;
                self.journal.set_meta("current_step_name", "")?;
                self.journal.set_meta("active_step_running", "false")?;
                self.journal.set_meta("total_cost_usd", "0.0")?;
                self.journal.set_meta("duplicate_tool_calls_prevented", "0")?;
                self.journal.set_meta("crash_recoveries", "0")?;
                self.journal.set_meta("active_duration_s", "0.0")?;
                self.journal.set_meta("paused_duration_s", "0.0")?;
                self.journal.set_meta("created_at_ts", &self.created_at_ts.to_string())?;
                self.journal.set_meta_raw_json("hash_version", &CURRENT_HASH_VERSION.to_string())?;

                self.journal.save_checkpoint(0, &self.context, "loop_init")?;
                self.journal.record_event(
                    EventType::LoopInit.as_str(),
                    &json!({
                        "loop_id": self.loop_id,
                        "task_name": self.task_name,
                        "initial_context": self.context
                    }),
                    0,
                )?;
            }
            Ok(())
        })();

        match res {
            Ok(()) => self.commit_or_rollback(),
            Err(e) => {
                let _ = self.journal.rollback();
                Err(e)
            }
        }
    }

    fn apply_rehydrated_state(&mut self, state_str: &str) -> Result<(), Box<dyn std::error::Error>> {
        self.state = state_str.parse::<LoopState>().unwrap_or(LoopState::Pending);
        if let Some(tname) = self.journal.get_meta("task_name")? {
            self.task_name = tname;
        }
        if let Some(s_idx) = self.journal.get_meta("current_step_idx")? {
            self.step_idx = s_idx.parse().unwrap_or(0);
        }
        self.persisted_step_idx = self.step_idx;
        if let Some(cname) = self.journal.get_meta("current_step_name")? {
            self.current_step_name = cname;
        }
        if let Some(arun) = self.journal.get_meta("active_step_running")? {
            self.active_step_running = arun == "true";
        }
        if let Some(cost) = self.journal.get_meta("total_cost_usd")? {
            self.total_cost_usd = cost.parse().unwrap_or(0.0);
        }
        if let Some(dups) = self.journal.get_meta("duplicate_tool_calls_prevented")? {
            self.duplicate_tool_calls_prevented = dups.parse().unwrap_or(0);
        }
        if let Some(crashes) = self.journal.get_meta("crash_recoveries")? {
            self.crash_recoveries = crashes.parse().unwrap_or(0);
        }
        if let Some(act) = self.journal.get_meta("active_duration_s")? {
            self.active_duration_s = act.parse().unwrap_or(0.0);
        }
        if let Some(pau) = self.journal.get_meta("paused_duration_s")? {
            self.paused_duration_s = pau.parse().unwrap_or(0.0);
        }
        if let Some(cts) = self.journal.get_meta("created_at_ts")? {
            self.created_at_ts = cts.parse().unwrap_or(0.0);
        }

        let (init_ctx, steps) = self.journal.get_step_history()?;
        self.rehydrated_steps = steps;
        let committed_count = self.rehydrated_steps.values().filter(|(_, done)| *done).count() as u32;
        if let Some(comp) = self.journal.get_meta("completed_steps")? {
            self.completed_steps = comp.parse().unwrap_or(committed_count);
        } else {
            self.completed_steps = committed_count;
        }

        if let Some((_, ctx, s_name)) = self.journal.get_latest_checkpoint()? {
            if self.current_step_name.is_empty() && !s_name.is_empty() {
                self.current_step_name = s_name;
            }
            if let Value::Object(map) = ctx {
                if let Value::Object(ref mut cur_map) = self.context {
                    cur_map.extend(map);
                } else {
                    self.context = Value::Object(map);
                }
            }
        } else if let Some(Value::Object(map)) = init_ctx {
            if let Value::Object(ref mut cur_map) = self.context {
                cur_map.extend(map);
            } else {
                self.context = Value::Object(map);
            }
        }

        self.replay_cursor = if !self.rehydrated_steps.is_empty() && self.state == LoopState::Running {
            Some(0)
        } else {
            None
        };
        Ok(())
    }

    fn require_writable(&self) -> Result<(), Box<dyn std::error::Error>> {
        if self.read_only {
            return Err(format!("Loop [{}] is opened read-only", self.loop_id).into());
        }
        Ok(())
    }

    fn commit_or_rollback(&self) -> Result<(), Box<dyn std::error::Error>> {
        if let Err(e) = self.journal.commit() {
            let _ = self.journal.rollback();
            return Err(e.into());
        }
        Ok(())
    }

    fn transition_to_in_tx(&self, new_state: LoopState, reason: &str) -> Result<(), Box<dyn std::error::Error>> {
        if !is_transition_allowed(self.state, new_state) {
            return Err(format!(
                "IllegalTransitionError: {} -> {} for loop [{}]",
                self.state.as_str(),
                new_state.as_str(),
                self.loop_id
            ).into());
        }
        let old = self.state;
        self.journal.set_meta("state", new_state.as_str())?;
        self.journal.record_event(
            EventType::StateTransition.as_str(),
            &json!({
                "from_state": old.as_str(),
                "to_state": new_state.as_str(),
                "reason": reason
            }),
            self.step_idx,
        )?;
        Ok(())
    }

    pub fn transition_to(&mut self, new_state: LoopState, reason: &str) -> Result<(), Box<dyn std::error::Error>> {
        self.require_writable()?;
        self.journal.begin_immediate()?;
        match self.transition_to_in_tx(new_state, reason) {
            Ok(()) => {
                self.commit_or_rollback()?;
                self.state = new_state;
                Ok(())
            }
            Err(e) => {
                let _ = self.journal.rollback();
                Err(e)
            }
        }
    }

    pub fn start(&mut self) -> Result<(), Box<dyn std::error::Error>> {
        self.require_writable()?;
        if self.state == LoopState::Running {
            return Ok(());
        }
        if self.state != LoopState::Pending {
            return Err(format!(
                "IllegalTransitionError: cannot start loop [{}] from {}",
                self.loop_id,
                self.state.as_str()
            ).into());
        }
        self.transition_to(LoopState::Running, "loop_started")
    }

    pub fn step_start(&mut self, step_name: &str, inputs: Option<&Value>) -> Result<u32, Box<dyn std::error::Error>> {
        self.require_writable()?;
        if self.state == LoopState::Pending {
            self.start()?;
        }
        if self.state != LoopState::Running {
            return Err(format!("Loop [{}] is {}; resume() required", self.loop_id, self.state.as_str()).into());
        }

        if let Some(cur) = self.replay_cursor {
            let cand_idx = cur + 1;
            if let Some((hist_name, hist_completed)) = self.rehydrated_steps.get(&cand_idx).cloned() {
                if step_name.is_empty() || hist_name == step_name {
                    self.replay_cursor = Some(cand_idx);
                    self.step_idx = cand_idx;
                    self.current_step_name = hist_name;
                    self.replaying_completed_step = hist_completed;
                    self.active_step_running = !hist_completed;
                    return Ok(self.step_idx);
                }
            }
            self.replay_cursor = None;
            self.replaying_completed_step = false;
        }

        if self.active_step_running && !step_name.is_empty() && step_name == self.current_step_name && self.step_idx > 0 {
            self.replaying_completed_step = false;
            return Ok(self.step_idx);
        }

        let next_idx = self.step_idx.max(self.persisted_step_idx) + 1;
        let next_name = if step_name.is_empty() {
            format!("step_{}", next_idx)
        } else {
            step_name.to_string()
        };
        self.journal.begin_immediate()?;
        let res = (|| -> Result<(), Box<dyn std::error::Error>> {
            self.journal.set_meta("current_step_idx", &next_idx.to_string())?;
            self.journal.set_meta("current_step_name", &next_name)?;
            self.journal.set_meta("active_step_running", "true")?;
            self.journal.record_event(
                EventType::StepStart.as_str(),
                &json!({
                    "step_name": next_name,
                    "inputs": inputs.unwrap_or(&json!({}))
                }),
                next_idx,
            )?;
            Ok(())
        })();
        match res {
            Ok(()) => {
                self.commit_or_rollback()?;
                self.replaying_completed_step = false;
                self.step_idx = next_idx;
                self.persisted_step_idx = next_idx;
                self.current_step_name = next_name;
                self.active_step_running = true;
                Ok(next_idx)
            }
            Err(e) => {
                let _ = self.journal.rollback();
                Err(e)
            }
        }
    }

    pub fn step_complete(&mut self, outputs: Option<&Value>, cost_usd: f64) -> Result<(), Box<dyn std::error::Error>> {
        self.require_writable()?;
        if self.state != LoopState::Running {
            return Err(format!("Loop [{}] is {}; RUNNING required", self.loop_id, self.state.as_str()).into());
        }
        if self.replaying_completed_step {
            if let Some(Value::Object(map)) = outputs {
                if let Value::Object(ref mut cur) = self.context {
                    cur.extend(map.clone());
                }
            }
            self.replaying_completed_step = false;
            self.active_step_running = false;
            return Ok(());
        }
        let mut next_ctx = self.context.clone();
        if let Some(out) = outputs {
            if let Value::Object(map) = out {
                if let Value::Object(ref mut cur) = next_ctx {
                    cur.extend(map.clone());
                }
            }
        }
        let next_cost = self.total_cost_usd + if cost_usd > 0.0 { cost_usd } else { 0.0 };
        let next_completed = self.completed_steps + 1;

        self.journal.begin_immediate()?;
        let res = (|| -> Result<(), Box<dyn std::error::Error>> {
            if cost_usd > 0.0 {
                self.journal.set_meta("total_cost_usd", &next_cost.to_string())?;
                self.journal.record_event(
                    EventType::CostRecorded.as_str(),
                    &json!({
                        "cost_usd": cost_usd,
                        "total_cost_usd": next_cost,
                        "model": "",
                        "route_info": {}
                    }),
                    self.step_idx,
                )?;
            }
            self.journal.set_meta("completed_steps", &next_completed.to_string())?;
            self.journal.set_meta("active_step_running", "false")?;
            self.journal.save_checkpoint(self.step_idx, &next_ctx, &self.current_step_name)?;
            self.journal.record_event(
                EventType::StepComplete.as_str(),
                &json!({
                    "step_name": self.current_step_name,
                    "outputs": outputs.unwrap_or(&json!({})),
                    "cost_usd": cost_usd
                }),
                self.step_idx,
            )?;
            Ok(())
        })();
        match res {
            Ok(()) => {
                self.commit_or_rollback()?;
                self.context = next_ctx;
                self.total_cost_usd = next_cost;
                self.completed_steps = next_completed;
                self.active_step_running = false;
                Ok(())
            }
            Err(e) => {
                let _ = self.journal.rollback();
                Err(e)
            }
        }
    }

    pub fn record_thought(&mut self, thought: &str) -> Result<(), Box<dyn std::error::Error>> {
        self.require_writable()?;
        if self.replaying_completed_step {
            return Ok(());
        }
        self.journal.begin_immediate()?;
        match self.journal.record_event(EventType::Thought.as_str(), &json!({ "thought": thought }), self.step_idx) {
            Ok(_) => self.commit_or_rollback(),
            Err(e) => {
                let _ = self.journal.rollback();
                Err(e.into())
            }
        }
    }

    pub fn record_cost(
        &mut self,
        cost_usd: f64,
        model: &str,
        route_info: Option<&Value>,
    ) -> Result<(), Box<dyn std::error::Error>> {
        self.require_writable()?;
        if self.replaying_completed_step {
            return Ok(());
        }
        let next_cost = self.total_cost_usd + cost_usd;
        self.journal.begin_immediate()?;
        let res = (|| -> Result<(), Box<dyn std::error::Error>> {
            self.journal.set_meta("total_cost_usd", &next_cost.to_string())?;
            self.journal.record_event(
                EventType::CostRecorded.as_str(),
                &json!({
                    "cost_usd": cost_usd,
                    "total_cost_usd": next_cost,
                    "model": model,
                    "route_info": route_info.unwrap_or(&json!({}))
                }),
                self.step_idx,
            )?;
            Ok(())
        })();
        match res {
            Ok(()) => {
                self.commit_or_rollback()?;
                self.total_cost_usd = next_cost;
                Ok(())
            }
            Err(e) => {
                let _ = self.journal.rollback();
                Err(e)
            }
        }
    }

    pub fn execute_tool<F>(
        &mut self,
        tool_name: &str,
        inputs: &Value,
        tool_fn: F,
    ) -> Result<Value, Box<dyn std::error::Error>>
    where
        F: FnOnce(&Value, &str) -> Result<Value, Box<dyn std::error::Error>>,
    {
        self.require_writable()?;
        if self.state != LoopState::Running {
            return Err(format!("Loop [{}] is {}; cannot execute tool", self.loop_id, self.state.as_str()).into());
        }
        let key = compute_idempotency_key(self.step_idx, tool_name, inputs);
        let loop_idemp_token = format!("{}:{}", self.loop_id, key);
        let call_id = format!("call_{}", &uuid::Uuid::new_v4().simple().to_string()[..8]);

        self.journal.begin_immediate()?;
        let mut cached_hit: Option<Value> = None;
        let mut next_dups = self.duplicate_tool_calls_prevented;
        let claim_tx = (|| -> Result<(), Box<dyn std::error::Error>> {
            let (status, existing) = self
                .journal
                .claim_idempotent_invocation(&key, tool_name, self.step_idx, inputs)?;
            if status == "COMMITTED" {
                let existing_val = existing.unwrap_or(Value::Null);
                next_dups += 1;
                self.journal.set_meta("duplicate_tool_calls_prevented", &next_dups.to_string())?;
                self.journal.record_event(
                    EventType::ToolCallResult.as_str(),
                    &json!({
                        "tool_name": tool_name,
                        "idempotency_key": key,
                        "cached": true,
                        "output": existing_val
                    }),
                    self.step_idx,
                )?;
                cached_hit = Some(existing_val);
                return Ok(());
            }
            if status != "NEW" {
                return Err(format!(
                    "LoopReconciliationRequired: loop [{}] tool '{}' key '{}' status={}",
                    self.loop_id, tool_name, key, status
                ).into());
            }
            self.journal.record_event(
                EventType::ToolCallStart.as_str(),
                &json!({
                    "call_id": call_id,
                    "tool_name": tool_name,
                    "idempotency_key": key,
                    "idempotency_token": loop_idemp_token,
                    "inputs": inputs
                }),
                self.step_idx,
            )?;
            Ok(())
        })();
        match claim_tx {
            Ok(()) => {
                self.commit_or_rollback()?;
                if let Some(hit) = cached_hit {
                    self.duplicate_tool_calls_prevented = next_dups;
                    return Ok(hit);
                }
            }
            Err(e) => {
                let _ = self.journal.rollback();
                return Err(e);
            }
        }

        let output = match tool_fn(inputs, &loop_idemp_token) {
            Ok(out) => out,
            Err(tool_err) => {
                let err_val = json!({"error": tool_err.to_string()});
                self.journal.begin_immediate()?;
                let ind_res = (|| -> Result<(), Box<dyn std::error::Error>> {
                    self.journal.mark_idempotent_status(&key, "INDETERMINATE", &err_val)?;
                    self.journal.record_event(
                        EventType::ToolCallResult.as_str(),
                        &json!({
                            "call_id": call_id,
                            "tool_name": tool_name,
                            "idempotency_key": key,
                            "status": "INDETERMINATE",
                            "error": tool_err.to_string(),
                            "cached": false
                        }),
                        self.step_idx,
                    )?;
                    Ok(())
                })();
                match ind_res {
                    Ok(()) => {
                        let _ = self.commit_or_rollback();
                    }
                    Err(_) => {
                        let _ = self.journal.rollback();
                    }
                }
                return Err(tool_err);
            }
        };

        self.journal.begin_immediate()?;
        let res = (|| -> Result<(), Box<dyn std::error::Error>> {
            self.journal.mark_idempotent_status(&key, "COMMITTED", &output)?;
            self.journal.record_event(
                EventType::ToolCallResult.as_str(),
                &json!({
                    "call_id": call_id,
                    "tool_name": tool_name,
                    "idempotency_key": key,
                    "cached": false,
                    "output": output
                }),
                self.step_idx,
            )?;
            Ok(())
        })();
        match res {
            Ok(()) => {
                self.commit_or_rollback()?;
                Ok(output)
            }
            Err(e) => {
                let _ = self.journal.rollback();
                Err(e)
            }
        }
    }

    pub fn reconcile_tool_call(
        &mut self,
        idempotency_key: &str,
        resolved_output: Option<&Value>,
        retry: bool,
    ) -> Result<(), Box<dyn std::error::Error>> {
        self.require_writable()?;
        if self.state != LoopState::Running {
            return Err(format!("Loop [{}] is {}; RUNNING required", self.loop_id, self.state.as_str()).into());
        }
        self.journal.begin_immediate()?;
        let res = (|| -> Result<(), Box<dyn std::error::Error>> {
            let rec = self
                .journal
                .get_idempotent_record(idempotency_key)?
                .ok_or_else(|| format!("Unknown idempotency_key '{}' in loop [{}]", idempotency_key, self.loop_id))?;
            if rec.0 == "COMMITTED" {
                return Ok(());
            }
            if retry {
                self.journal.clear_idempotent_claim(idempotency_key)?;
                self.journal.record_event(
                    EventType::ToolCallResult.as_str(),
                    &json!({
                        "idempotency_key": idempotency_key,
                        "reconciled": "RETRY_CLEARED"
                    }),
                    self.step_idx,
                )?;
            } else {
                let out_val = resolved_output.cloned().unwrap_or(Value::Null);
                self.journal.mark_idempotent_status(idempotency_key, "COMMITTED", &out_val)?;
                self.journal.record_event(
                    EventType::ToolCallResult.as_str(),
                    &json!({
                        "idempotency_key": idempotency_key,
                        "reconciled": "COMMITTED",
                        "output": out_val,
                        "cached": false
                    }),
                    self.step_idx,
                )?;
            }
            Ok(())
        })();
        match res {
            Ok(()) => self.commit_or_rollback(),
            Err(e) => {
                let _ = self.journal.rollback();
                Err(e)
            }
        }
    }

    pub fn pause(&mut self, reason: &str, checkpoint: Option<&Value>) -> Result<(), Box<dyn std::error::Error>> {
        self.require_writable()?;
        if self.state != LoopState::Running {
            return Err(format!("Loop [{}] is {}; RUNNING required to pause", self.loop_id, self.state.as_str()).into());
        }
        let now_ts = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs_f64();
        let mut next_ctx = self.context.clone();
        if let Some(ckpt) = checkpoint {
            if let Value::Object(map) = ckpt {
                if let Value::Object(ref mut cur) = next_ctx {
                    cur.extend(map.clone());
                }
            }
        }

        self.journal.begin_immediate()?;
        let res = (|| -> Result<(), Box<dyn std::error::Error>> {
            self.transition_to_in_tx(LoopState::Paused, reason)?;
            self.journal.set_meta("pause_reason", reason)?;
            self.journal.set_meta("paused_at_ts", &now_ts.to_string())?;
            self.journal.save_checkpoint(self.step_idx, &next_ctx, &self.current_step_name)?;
            self.journal.record_event(
                EventType::PauseRequested.as_str(),
                &json!({
                    "reason": reason,
                    "step_idx": self.step_idx,
                    "checkpoint": checkpoint.unwrap_or(&json!({}))
                }),
                self.step_idx,
            )?;
            Ok(())
        })();
        match res {
            Ok(()) => {
                self.commit_or_rollback()?;
                self.state = LoopState::Paused;
                self.context = next_ctx;
                Ok(())
            }
            Err(e) => {
                let _ = self.journal.rollback();
                Err(e)
            }
        }
    }

    pub fn resume(&mut self, approval_payload: Option<&Value>) -> Result<Value, Box<dyn std::error::Error>> {
        self.require_writable()?;
        if self.state != LoopState::Paused {
            return Err(format!(
                "Cannot resume loop [{}] in state {}; must be PAUSED",
                self.loop_id,
                self.state.as_str()
            ).into());
        }
        if let Some(val) = approval_payload {
            if !val.is_object() {
                return Err("approval_payload must be a JSON object".into());
            }
        }

        let now_ts = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs_f64();
        self.journal.begin_immediate()?;
        let mut next_ctx = self.context.clone();
        let mut next_paused = self.paused_duration_s;

        let res = (|| -> Result<(), Box<dyn std::error::Error>> {
            let db_state = self.journal.get_meta("state")?.unwrap_or_default();
            if db_state != LoopState::Paused.as_str() {
                return Err(format!("Durable state mismatch: expected PAUSED, got {}", db_state).into());
            }
            let paused_at_ts: f64 = self
                .journal
                .get_meta("paused_at_ts")?
                .and_then(|v| v.parse().ok())
                .unwrap_or(now_ts);
            let pause_duration = (now_ts - paused_at_ts).max(0.0);
            next_paused += pause_duration;
            self.journal.set_meta("paused_duration_s", &next_paused.to_string())?;

            if let Some(Value::Object(map)) = approval_payload {
                if let Value::Object(ref mut cur) = next_ctx {
                    cur.extend(map.clone());
                }
            }
            self.journal.save_checkpoint(self.step_idx, &next_ctx, "resume_approval")?;
            self.journal.record_event(
                EventType::ResumeAck.as_str(),
                &json!({
                    "step_idx": self.step_idx,
                    "approval_payload": approval_payload.unwrap_or(&json!({})),
                    "paused_duration_s": pause_duration
                }),
                self.step_idx,
            )?;
            self.transition_to_in_tx(LoopState::Running, "resumed_with_approval")?;
            Ok(())
        })();

        match res {
            Ok(()) => {
                self.commit_or_rollback()?;
                self.state = LoopState::Running;
                self.context = next_ctx;
                self.paused_duration_s = next_paused;
                if !self.rehydrated_steps.is_empty() {
                    self.replay_cursor = Some(0);
                }
                Ok(self.context.clone())
            }
            Err(e) => {
                let _ = self.journal.rollback();
                Err(e)
            }
        }
    }

    pub fn complete(&mut self, final_output: Option<&Value>) -> Result<LoopReceipt, Box<dyn std::error::Error>> {
        self.require_writable()?;
        if self.state != LoopState::Running {
            return Err(format!("Loop [{}] is {}; RUNNING required", self.loop_id, self.state.as_str()).into());
        }
        let now_ts = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs_f64();
        let total_wall = (now_ts - self.created_at_ts).max(0.01);
        let next_active = (total_wall - self.paused_duration_s).max(0.01);

        self.journal.begin_immediate()?;
        let res = (|| -> Result<(), Box<dyn std::error::Error>> {
            self.transition_to_in_tx(LoopState::Completed, "loop_completed")?;
            if let Some(out) = final_output {
                self.journal.set_meta("final_output", &out.to_string())?;
            }
            self.journal.set_meta("active_duration_s", &next_active.to_string())?;
            self.journal.record_event(
                EventType::LoopComplete.as_str(),
                &json!({
                    "final_output": final_output.unwrap_or(&json!("success")),
                    "total_steps": self.completed_steps,
                    "total_cost_usd": self.total_cost_usd
                }),
                self.step_idx,
            )?;
            Ok(())
        })();
        match res {
            Ok(()) => {
                self.commit_or_rollback()?;
                self.state = LoopState::Completed;
                self.active_duration_s = next_active;
            }
            Err(e) => {
                let _ = self.journal.rollback();
                return Err(e);
            }
        }

        let (is_valid, total_events, _) = self.journal.verify_chain()?;
        let receipt = LoopReceipt {
            loop_id: self.loop_id.clone(),
            total_steps: self.completed_steps,
            duplicate_tool_calls_prevented: self.duplicate_tool_calls_prevented,
            crash_recoveries: self.crash_recoveries,
            active_duration_s: (self.active_duration_s * 100.0).round() / 100.0,
            paused_duration_s: (self.paused_duration_s * 100.0).round() / 100.0,
            total_cost_usd: (self.total_cost_usd * 10000.0).round() / 10000.0,
            chain_verified: is_valid,
            total_events,
            state: self.state.as_str().to_string(),
            final_output: final_output.cloned(),
        };

        let cfg = StorageConfig {
            storage_dir: self.storage_dir.clone(),
            ..StorageConfig::default()
        };
        let _ = prune_journals(&cfg);

        Ok(receipt)
    }

    pub fn fail(&mut self, error: &str) -> Result<(), Box<dyn std::error::Error>> {
        self.require_writable()?;
        self.journal.begin_immediate()?;
        let res = (|| -> Result<(), Box<dyn std::error::Error>> {
            self.transition_to_in_tx(LoopState::Failed, error)?;
            self.journal.set_meta("error_message", error)?;
            self.journal.record_event(
                EventType::LoopFail.as_str(),
                &json!({ "error": error, "step_idx": self.step_idx }),
                self.step_idx,
            )?;
            Ok(())
        })();
        match res {
            Ok(()) => {
                self.commit_or_rollback()?;
                self.state = LoopState::Failed;
                Ok(())
            }
            Err(e) => {
                let _ = self.journal.rollback();
                Err(e)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn crash_rerun_executes_committed_tool_once_and_reconciles_indeterminate() {
        let tmp = std::env::temp_dir().join(format!("zeroloop_rs_test_{}", uuid::Uuid::new_v4().simple()));
        let _ = std::fs::create_dir_all(&tmp);
        let calls = AtomicUsize::new(0);

        {
            let mut lp = DurableLoop::new(Some("rs_crash_test".to_string()), "t", Some(tmp.clone()), None).unwrap();
            let s1 = lp.step_start("step_one", None).unwrap();
            assert_eq!(s1, 1);
            let res = lp
                .execute_tool("charge", &json!({"amt": 10}), |_, tok| {
                    assert!(tok.starts_with("rs_crash_test:"));
                    calls.fetch_add(1, Ordering::SeqCst);
                    Ok(json!({"ok": true}))
                })
                .unwrap();
            assert_eq!(res["ok"], true);
            lp.step_complete(Some(&json!({"done": 1})), 0.0).unwrap();
        }

        // Simulate crash reload and top-of-script rerun
        {
            let mut reloaded = DurableLoop::load("rs_crash_test", Some(&tmp)).unwrap();
            assert_eq!(reloaded.completed_steps, 1);
            let s1_replay = reloaded.step_start("step_one", None).unwrap();
            assert_eq!(s1_replay, 1);
            let res2 = reloaded
                .execute_tool("charge", &json!({"amt": 10}), |_, _| {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Ok(json!({"ok": false}))
                })
                .unwrap();
            assert_eq!(res2["ok"], true);
            assert_eq!(calls.load(Ordering::SeqCst), 1);
            reloaded.step_complete(Some(&json!({"done": 1})), 0.0).unwrap();
            assert_eq!(reloaded.completed_steps, 1);

            let s2 = reloaded.step_start("step_two", None).unwrap();
            assert_eq!(s2, 2);
            let err = reloaded.execute_tool("fail_once", &json!({"x": 1}), |_, _| Err("boom".into()));
            assert!(err.is_err());
            let err2 = reloaded.execute_tool("fail_once", &json!({"x": 1}), |_, _| Ok(json!({"ok": true})));
            assert!(err2.unwrap_err().to_string().contains("LoopReconciliationRequired"));
            let ikey = compute_idempotency_key(s2, "fail_once", &json!({"x": 1}));
            reloaded.reconcile_tool_call(&ikey, Some(&json!({"reconciled": true})), false).unwrap();
            let after = reloaded.execute_tool("fail_once", &json!({"x": 1}), |_, _| Ok(json!({"ok": false}))).unwrap();
            assert_eq!(after["reconciled"], true);
        }

        let _ = std::fs::remove_dir_all(&tmp);
    }
}
