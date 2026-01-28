use anyhow::{Result, anyhow};
use serde::{Serialize, Deserialize};
use std::collections::{HashMap, VecDeque};
use sled::Db;use base64::Engine;
use grid_proto::generated::{JobSpec, JobLog};

#[derive(Serialize, Deserialize, Debug, Clone)]
struct SerializableJobSpec {
    pub id: String,
    pub command: String,
    pub args: Vec<String>,
    pub env: HashMap<String,String>,
    pub req_tags: Vec<String>,
}

impl From<&JobSpec> for SerializableJobSpec {
    fn from(s: &JobSpec) -> Self {
        SerializableJobSpec {
            id: s.id.clone(),
            command: s.command.clone(),
            args: s.args.clone(),
            env: s.env.clone(),
            req_tags: s.req_tags.clone(),
        }
    }
}

impl SerializableJobSpec {
    fn to_prost(&self) -> JobSpec {
        JobSpec {
            id: self.id.clone(),
            command: self.command.clone(),
            args: self.args.clone(),
            env: self.env.clone(),
            req_tags: self.req_tags.clone(),
        }
    }
}

pub struct Persistence {
    db: Db,
}

impl Persistence {
    pub fn open(path: &str) -> Result<Self> {
        let db = sled::open(path).map_err(|e| anyhow!("failed opening sled db: {}", e))?;
        Ok(Persistence { db })
    }

    pub fn save_job(&self, spec: &JobSpec, state: &str, exit_code: Option<i32>) -> Result<()> {
        let tree = self.db.open_tree("jobs")?;
        let ser = SerializableJobSpec::from(spec);
        let meta = serde_json::json!({
            "spec": serde_json::to_value(&ser)?,
            "state": state,
            "exit_code": exit_code,
        });
        tree.insert(spec.id.as_bytes(), serde_json::to_vec(&meta)?)?;
        tree.flush()?;
        Ok(())
    }

    pub fn update_job_state(&self, job_id: &str, state: &str, exit_code: Option<i32>) -> Result<()> {
        let tree = self.db.open_tree("jobs")?;
        if let Some(v) = tree.get(job_id.as_bytes())? {
            let mut meta: serde_json::Value = serde_json::from_slice(&v)?;
            meta["state"] = serde_json::Value::String(state.to_string());
            meta["exit_code"] = serde_json::to_value(exit_code)?;
            tree.insert(job_id.as_bytes(), serde_json::to_vec(&meta)?)?;
            tree.flush()?;
            Ok(())
        } else {
            Err(anyhow!("job {} not found", job_id))
        }
    }

    pub fn append_log(&self, job_id: &str, log: &JobLog) -> Result<()> {
        let tree = self.db.open_tree("logs")?;
        let key = format!("logs:{}", job_id);
        let mut vec: Vec<serde_json::Value> = if let Some(v) = tree.get(key.as_bytes())? {
            serde_json::from_slice(&v)?
        } else { Vec::new() };

        let entry = serde_json::json!({
            "time": log.time.as_ref().map(|t| t.seconds).unwrap_or(0),
            "stream": log.stream.clone(),
            "node": log.node_id.clone(),
            "data": base64::engine::general_purpose::STANDARD.encode(&log.data),
        });
        vec.push(entry);
        tree.insert(key.as_bytes(), serde_json::to_vec(&vec)?)?;
        tree.flush()?;
        Ok(())
    }

    pub fn load_queue(&self) -> Result<VecDeque<String>> {
        let tree = self.db.open_tree("meta")?;
        if let Some(v) = tree.get(b"queue")? {
            let ids: Vec<String> = serde_json::from_slice(&v)?;
            Ok(VecDeque::from(ids))
        } else {
            Ok(VecDeque::new())
        }
    }

    pub fn save_queue(&self, q: &VecDeque<String>) -> Result<()> {
        let tree = self.db.open_tree("meta")?;
        let v = serde_json::to_vec(&Vec::<String>::from(q.clone()))?;
        tree.insert(b"queue", v)?;
        tree.flush()?;
        Ok(())
    }

    pub fn get_job_state(&self, job_id: &str) -> Result<Option<(String, Option<i32>)>> {
        let tree = self.db.open_tree("jobs")?;
        if let Some(v) = tree.get(job_id.as_bytes())? {
            let meta: serde_json::Value = serde_json::from_slice(&v)?;
            let state = meta["state"].as_str().unwrap_or("").to_string();
            let exit_code = if meta["exit_code"].is_null() { None } else { Some(meta["exit_code"].as_i64().unwrap_or(-1) as i32) };
            Ok(Some((state, exit_code)))
        } else { Ok(None) }
    }

    pub fn load_job_spec(&self, job_id: &str) -> Result<Option<JobSpec>> {
        let tree = self.db.open_tree("jobs")?;
        if let Some(v) = tree.get(job_id.as_bytes())? {
            let meta: serde_json::Value = serde_json::from_slice(&v)?;
            if let Some(spec_val) = meta.get("spec") {
                let serial: SerializableJobSpec = serde_json::from_value(spec_val.clone())?;
                Ok(Some(serial.to_prost()))
            } else { Ok(None) }
        } else { Ok(None) }
    }
}
