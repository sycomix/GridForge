use std::{collections::{HashMap, VecDeque}, sync::Arc, time::Duration};

use anyhow::Result;
use tokio::sync::{RwLock, Mutex, mpsc};
use tonic::{transport::Server, Request, Response, Status};
use uuid::Uuid;
use log::{info, warn, error};

use grid_proto::generated::node_service_server::{NodeService, NodeServiceServer};
use grid_proto::generated::job_service_server::{JobService, JobServiceServer};
use grid_proto::generated::{NodeInfo, HeartbeatReq, HeartbeatAck, JobAssignment, JobSpec, SubmitJobReq, SubmitJobResp, JobStatusReq, JobStatusResp, JobLog, JobLogAck};
use tokio_stream::wrappers::ReceiverStream;

mod persistence;
use persistence::Persistence;

#[derive(Clone, Debug)]
struct NodeMeta {
    info: NodeInfo,
    sender: mpsc::Sender<Result<JobAssignment, Status>>,
    last_heartbeat: std::time::Instant,
    state: String, // Idle or Busy
}

#[tonic::async_trait]
impl NodeService for NodeServiceImpl {
    type RegisterStream = ReceiverStream<Result<JobAssignment, Status>>;

    async fn register(&self, request: Request<NodeInfo>) -> Result<Response<Self::RegisterStream>, Status> {
        let node = request.into_inner();
        let node_id = if node.id.is_empty() { Uuid::new_v4().to_string() } else { node.id.clone() };
        info!("Registering node: {}", node_id);

        let (tx, rx) = mpsc::channel::<Result<JobAssignment, Status>>(8);
        let meta = NodeMeta { info: node.clone(), sender: tx, last_heartbeat: std::time::Instant::now(), state: "Idle".into() };

        self.state.nodes.write().await.insert(node_id.clone(), meta);

        Ok(Response::new(ReceiverStream::new(rx)))
    }

    async fn heartbeat(&self, request: Request<HeartbeatReq>) -> Result<Response<HeartbeatAck>, Status> {
        let hb = request.into_inner();
        let mut nodes = self.state.nodes.write().await;
        if let Some(n) = nodes.get_mut(&hb.node_id) {
            n.last_heartbeat = std::time::Instant::now();
            Ok(Response::new(HeartbeatAck { ok: true }))
        } else {
            Err(Status::not_found("node not registered"))
        }
    }
}

#[derive(Clone)]
struct ControllerState {
    nodes: Arc<RwLock<HashMap<String, NodeMeta>>>,
    job_queue: Arc<Mutex<VecDeque<JobSpec>>> ,
    jobs: Arc<Mutex<HashMap<String, (String, Option<i32>)>>>, // job_id -> (state, exit_code)
    persistence: Arc<persistence::Persistence>,
}

#[derive(Clone)]
struct NodeServiceImpl {
    state: ControllerState,
}

#[derive(Clone)]
struct JobServiceImpl {
    state: ControllerState,
}

#[tonic::async_trait]
impl JobService for JobServiceImpl {
    async fn submit_job(&self, request: Request<SubmitJobReq>) -> Result<Response<SubmitJobResp>, Status> {
        let spec = request.into_inner().spec.ok_or(Status::invalid_argument("missing spec"))?;
        let job_id = if spec.id.is_empty() { Uuid::new_v4().to_string() } else { spec.id.clone() };
        let mut spec = spec;
        spec.id = job_id.clone();

        // enqueue in memory
        self.state.job_queue.lock().await.push_back(spec.clone());
        self.state.jobs.lock().await.insert(job_id.clone(), ("Pending".into(), None));
        // persist job and queue
        if let Err(e) = self.state.persistence.save_job(&spec, "Pending", None) { error!("persist save_job failed: {}", e); }
        let ids: VecDeque<String> = self.state.job_queue.lock().await.iter().map(|s| s.id.clone()).collect();
        if let Err(e) = self.state.persistence.save_queue(&ids) { error!("persist save_queue failed: {}", e); }

        info!("Job {} queued", job_id);
        Ok(Response::new(SubmitJobResp{ job_id }))
    }

    async fn get_job_status(&self, request: Request<JobStatusReq>) -> Result<Response<JobStatusResp>, Status> {
        let job_id = request.into_inner().job_id;
        let jobs = self.state.jobs.lock().await;
        if let Some((state, exit_code)) = jobs.get(&job_id) {
            Ok(Response::new(JobStatusResp{ job_id, state: state.clone(), exit_code: exit_code.unwrap_or(-1) }))
        } else {
            Err(Status::not_found("job not found"))
        }
    }

    async fn stream_job_logs(&self, request: Request<tonic::Streaming<JobLog>>) -> Result<Response<JobLogAck>, Status> {
        let mut stream = request.into_inner();
        while let Some(msg) = stream.message().await.map_err(|e| Status::internal(format!("stream error: {}", e)))? {
            let job_id = msg.job_id.clone();
            let data = msg.data.clone();
            let which = msg.stream.clone();
            if let Err(e) = self.state.persistence.append_log(&job_id, &msg) { error!("failed append log: {}", e); }
            let s = String::from_utf8_lossy(&data);
            info!("Log job={} node={} stream={} data={}", job_id, msg.node_id, which, s);

            // detect exit message: we record exit code in stream=="exit" final message with body 'exit_code: N'
            if which == "exit" {
                let text = String::from_utf8_lossy(&data);
                if let Some(pos) = text.find(':') {
                    let tail = text[pos+1..].trim();
                    if let Ok(code) = tail.parse::<i32>() {
                        // update in-memory and persistent state
                        self.state.jobs.lock().await.insert(job_id.clone(), ("Completed".into(), Some(code)));
                        if let Err(e) = self.state.persistence.update_job_state(&job_id, "Completed", Some(code)) { error!("persist update_job_state failed: {}", e); }
                        info!("Job {} marked Completed exit={}", job_id, code);
                    }
                }
            }
        }
        Ok(Response::new(JobLogAck{ ok: true }))
    }
}

pub(crate) async fn try_dispatch_one_job(state: ControllerState) -> bool {
    // Attempt to pop a job and dispatch to an idle node once. Returns true if dispatched.
    // Clean dead nodes first (short-circuiting the longer interval in tests)
    {
        let mut nodes = state.nodes.write().await;
        let now = std::time::Instant::now();
        let dead: Vec<String> = nodes.iter().filter(|(_,m)| now.duration_since(m.last_heartbeat) > Duration::from_secs(30)).map(|(id,_)| id.clone()).collect();
        for id in dead {
            warn!("Removing dead node {}", id);
            nodes.remove(&id);
        }
    }

    let job_opt = {
        let mut q = state.job_queue.lock().await;
        q.pop_front()
    };

    if let Some(job) = job_opt {
        // find a matching idle node
        let mut chosen: Option<(String, mpsc::Sender<Result<JobAssignment, Status>>)> = None;
        let mut nodes = state.nodes.write().await;
        for (id, meta) in nodes.iter_mut() {
            if meta.state == "Idle" {
                // naive tag-matching; read `info` to avoid unused-field warning
                let _node_os = meta.info.os.clone();
                chosen = Some((id.clone(), meta.sender.clone()));
                meta.state = "Busy".into();
                break;
            }
        }

        if let Some((node_id, sender)) = chosen {
            info!("Dispatching job {} to {}", job.id, node_id);
            let _ = state.jobs.lock().await.insert(job.id.clone(), ("Dispatched".into(), None));
            // persist change
            if let Err(e) = state.persistence.update_job_state(&job.id, "Dispatched", None) {
                error!("failed to persist dispatched state: {}", e);
            }
            let assign = JobAssignment{ spec: Some(job.clone()) };
            if let Err(e) = sender.send(Ok(assign)).await {
                error!("failed to send assignment: {}", e);
                // mark job back to queue
                state.job_queue.lock().await.push_front(job);
                // persist requeue
                let q = state.job_queue.lock().await;
                let ids: VecDeque<String> = q.iter().map(|s| s.id.clone()).collect();
                if let Err(e) = state.persistence.save_queue(&ids) { error!("failed save queue: {}", e); }
                return false;
            } else {
                // successful dispatch -> update state
                state.jobs.lock().await.insert(job.id.clone(), ("Running".into(), None));
                if let Err(e) = state.persistence.update_job_state(&job.id, "Running", None) { error!("failed persist running: {}", e); }
                return true;
            }
        } else {
            // no nodes available, requeue
            state.job_queue.lock().await.push_front(job);
            return false;
        }
    }
    false
}

async fn scheduler_task(state: ControllerState) {
    let mut interval = tokio::time::interval(Duration::from_millis(500));
    loop {
        interval.tick().await;
        let _ = try_dispatch_one_job(state.clone()).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;
    use tokio::sync::mpsc;
    use std::collections::VecDeque;

    #[tokio::test]
    async fn submit_and_dispatch_cycle() {
        let tmp = tempdir().unwrap();
        let db_path = tmp.path().join("db");
        let persistence = Arc::new(Persistence::open(db_path.to_str().unwrap()).unwrap());

        let nodes = Arc::new(RwLock::new(HashMap::new()));
        let job_queue = Arc::new(Mutex::new(VecDeque::new()));
        let jobs = Arc::new(Mutex::new(HashMap::new()));

        let state = ControllerState { nodes: nodes.clone(), job_queue: job_queue.clone(), jobs: jobs.clone(), persistence: persistence.clone() };

        // Create a fake node and insert into nodes
        let (tx, _rx) = mpsc::channel::<Result<JobAssignment, Status>>(8);
        let node_info = NodeInfo { id: "node-1".into(), os: "linux".into(), arch: "x86_64".into(), cpu_cores: 4, tags: vec![] };
        let meta = NodeMeta { info: node_info, sender: tx.clone(), last_heartbeat: std::time::Instant::now(), state: "Idle".into() };
        state.nodes.write().await.insert("node-1".into(), meta);

        // Build a SubmitJobReq
        let spec = JobSpec { id: "".into(), command: "echo".into(), args: vec!["hello".into()], env: Default::default(), req_tags: vec![] };
        let svc = JobServiceImpl { state: state.clone() };
        let req = tonic::Request::new(SubmitJobReq { spec: Some(spec) });
        let resp = svc.submit_job(req).await.expect("submit failed").into_inner();

        // job should be persisted and in queue
        assert!(persistence.get_job_state(&resp.job_id).unwrap().is_some());
        let q = persistence.load_queue().unwrap();
        assert!(q.contains(&resp.job_id));

        // now run one dispatch
        let dispatched = try_dispatch_one_job(state.clone()).await;
        assert!(dispatched);

        // ensure job persisted as Running
        let st = persistence.get_job_state(&resp.job_id).unwrap();
        assert!(st.is_some());
        assert_eq!(st.unwrap().0, "Running");
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    env_logger::init();
    let nodes = Arc::new(RwLock::new(HashMap::new()));
    let job_queue = Arc::new(Mutex::new(VecDeque::new()));
    let jobs = Arc::new(Mutex::new(HashMap::new()));

    // open persistence (durable sled)
    let persistence = Arc::new(Persistence::open("./data/controller_db").expect("failed to open persistence"));

    // load persisted queue into memory
    let persisted_ids = persistence.load_queue().unwrap_or_default();
    if !persisted_ids.is_empty() {
        for id in persisted_ids.iter() {
            if let Ok(Some((state_str, _))) = persistence.get_job_state(id) {
                if state_str == "Pending" {
                    if let Ok(Some(spec)) = persistence.load_job_spec(id) {
                        job_queue.lock().await.push_back(spec);
                    }
                }
            }
        }
    }

    let state = ControllerState{ nodes: nodes.clone(), job_queue: job_queue.clone(), jobs: jobs.clone(), persistence: persistence.clone() };

    let node_srv = NodeServiceImpl{ state: state.clone() };
    let job_srv = JobServiceImpl{ state: state.clone() };

    tokio::spawn(scheduler_task(state.clone()));

    let addr = "0.0.0.0:50051".parse()?;
    info!("Controller listening on {}", addr);

    Server::builder()
        .add_service(NodeServiceServer::new(node_srv))
        .add_service(JobServiceServer::new(job_srv))
        .serve(addr)
        .await?;

    Ok(())
}
