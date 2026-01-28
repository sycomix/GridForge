use clap::{Parser, Subcommand};
use anyhow::Result;

use grid_proto::generated::job_service_client::JobServiceClient;
use grid_proto::generated::{SubmitJobReq, JobSpec, JobStatusReq};

#[derive(Parser)]
#[command(name = "grid-cli")]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    Submit { name: String, cmd: String, args: Vec<String> },
    Status { job_id: String },
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    let controller = std::env::var("CONTROLLER_ADDR").unwrap_or_else(|_| "http://127.0.0.1:50051".into());
    let mut client = JobServiceClient::connect(controller).await?;

    match cli.command {
        Commands::Submit { name, cmd, args } => {
            let spec = JobSpec { id: name.clone(), command: cmd, args, env: Default::default(), req_tags: vec![] };
            let req = SubmitJobReq { spec: Some(spec) };
            let resp = client.submit_job(req).await?.into_inner();
            println!("Job ID: {}", resp.job_id);
        }
        Commands::Status { job_id } => {
            let req = JobStatusReq { job_id: job_id.clone() };
            let resp = client.get_job_status(req).await?.into_inner();
            println!("Job {} state={} exit={}", resp.job_id, resp.state, resp.exit_code);
        }
    }

    Ok(())
}
