use anyhow::Result;
use log::{info, error};
use tokio::process::Command;
use tokio::time::{sleep, Duration};
use uuid::Uuid;

use grid_proto::generated::node_service_client::NodeServiceClient;
use grid_proto::generated::job_service_client::JobServiceClient;
use grid_proto::generated::{NodeInfo, HeartbeatReq, JobLog};
use prost_types::Timestamp;
use sysinfo::SystemExt;
use tokio::io::AsyncBufReadExt;

#[tokio::main]
async fn main() -> Result<()> {
    env_logger::init();
    let controller = std::env::var("CONTROLLER_ADDR").unwrap_or_else(|_| "http://127.0.0.1:50051".into());
    let node_id = std::env::var("NODE_ID").unwrap_or_else(|_| Uuid::new_v4().to_string());

    // gather system info
    let mut sys = sysinfo::System::new_all();
    sys.refresh_cpu();
    sys.refresh_system();
    let cpu_cores = sys.cpus().len() as u32;
    let os = sys.name().unwrap_or_default();
    let arch = std::env::consts::ARCH.to_string();

    let mut client = NodeServiceClient::connect(controller.clone()).await?;
    let info = NodeInfo { id: node_id.clone(), os, arch, cpu_cores, tags: vec![] };

    // Register and get a stream of JobAssignment
    let mut stream = client.register(info).await?.into_inner();

    // spawn heartbeat task
    let mut hb_client = NodeServiceClient::connect(controller.clone()).await?;
    let hb_node = node_id.clone();
    tokio::spawn(async move {
        loop {
            let req = HeartbeatReq { node_id: hb_node.clone(), time: Some(Timestamp::from(std::time::SystemTime::now())) };
            match hb_client.heartbeat(req).await {
                Ok(_) => {}
                Err(e) => { error!("heartbeat error: {}", e); }
            }
            sleep(Duration::from_secs(5)).await;
        }
    });

    let job_client = JobServiceClient::connect(controller).await?;

    // main loop: listen for job assignments
    while let Some(assign) = stream.message().await? {
        if let Some(spec) = assign.spec {
            info!("Received job {} command={} args={:?}", spec.id, spec.command, spec.args);
            // spawn process
            let mut cmd = Command::new(&spec.command);
            for a in spec.args.iter() { cmd.arg(a); }
            match cmd.stdout(std::process::Stdio::piped()).stderr(std::process::Stdio::piped()).spawn() {
                Ok(mut child) => {
                    let jid = spec.id.clone();

                    // Create a channel for logs and spawn a task to stream them to the controller
                    let (log_tx, log_rx) = tokio::sync::mpsc::channel::<JobLog>(128);
                    let mut job_client_clone = job_client.clone();
                    let node_id_clone = node_id.clone();
                    tokio::spawn(async move {
                        // Wrap the receiver into a Stream for tonic
                        let out_stream = tokio_stream::wrappers::ReceiverStream::new(log_rx);
                        match job_client_clone.stream_job_logs(tonic::Request::new(out_stream)).await {
                            Ok(resp) => { info!("stream_job_logs ack ok={}", resp.into_inner().ok); }
                            Err(e) => { error!("error streaming job logs: {}", e); }
                        }
                    });

                    // Read stdout and stderr and send lines as JobLog messages
                    if let Some(stdout) = child.stdout.take() {
                        let mut rdr = tokio::io::BufReader::new(stdout).lines();
                        let tx = log_tx.clone();
                        let jid2 = jid.clone();
                        let node_id2 = node_id.clone();
                        tokio::spawn(async move {
                            while let Ok(Some(line)) = rdr.next_line().await {
                                let jl = JobLog{ job_id: jid2.clone(), node_id: node_id2.clone(), stream: "stdout".into(), data: line.into_bytes(), time: Some(Timestamp::from(std::time::SystemTime::now())) };
                                if tx.send(jl).await.is_err() { break; }
                            }
                        });
                    }
                    if let Some(stderr) = child.stderr.take() {
                        let mut rdr = tokio::io::BufReader::new(stderr).lines();
                        let tx = log_tx.clone();
                        let jid2 = jid.clone();
                        let node_id2 = node_id.clone();
                        tokio::spawn(async move {
                            while let Ok(Some(line)) = rdr.next_line().await {
                                let jl = JobLog{ job_id: jid2.clone(), node_id: node_id2.clone(), stream: "stderr".into(), data: line.into_bytes(), time: Some(Timestamp::from(std::time::SystemTime::now())) };
                                if tx.send(jl).await.is_err() { break; }
                            }
                        });
                    }

                    // Wait for process to finish
                    let status = child.wait().await;
                    let code = status.map(|s| s.code().unwrap_or(-1)).unwrap_or(-1);
                    info!("Job {} exited with {}", jid, code);

                    // send final log with exit code
                    let final_log = JobLog{ job_id: jid.clone(), node_id: node_id_clone.clone(), stream: "exit".into(), data: format!("exit_code: {}", code).into_bytes(), time: Some(Timestamp::from(std::time::SystemTime::now())) };
                    // best-effort send
                    let _ = log_tx.send(final_log).await;
                    // drop the sender to close the stream
                    drop(log_tx);
                }
                Err(e) => { error!("failed spawn: {}", e); }
            }
        }
    }

    Ok(())
}
