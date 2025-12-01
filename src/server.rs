use async_stream::try_stream;
use futures::Stream;
use std::pin::Pin;
use tonic::transport::Server;
use tonic::{Request, Response, Status};

pub mod metrics {
    tonic::include_proto!("metrics");
}

use metrics::metrics_service_server::{MetricsService, MetricsServiceServer};
use metrics::{Ack, AgentMessage, SystemInfo};

#[derive(Debug, Default)]
pub struct MetricsServer;

// Type alias pour le flux de sortie
type AckStream = Pin<Box<dyn Stream<Item = Result<Ack, Status>> + Send>>;

#[tonic::async_trait]
impl MetricsService for MetricsServer {
    type StreamMetricsStream = AckStream;

    async fn send_system_info(
        &self,
        request: Request<SystemInfo>,
    ) -> Result<Response<Ack>, Status> {
        let info = request.into_inner();

        println!(
            "System info received: name={}, kernel={}, os={}, host={}",
            info.name, info.kernel_version, info.os_version, info.host_name
        );

        Ok(Response::new(Ack {
            success: true,
            message: "System info registered".into(),
        }))
    }

    async fn stream_metrics(
        &self,
        request: Request<tonic::Streaming<AgentMessage>>,
    ) -> Result<Response<Self::StreamMetricsStream>, Status> {
        let mut inbound = request.into_inner();

        let output = try_stream! {
            while let Some(msg) = inbound.message().await? {
                if let Some(cpu) = msg.cpu {
                    println!(
                        "[{}] CPU Usage: {:.2}%",
                        msg.agent_id,
                        cpu.usage_percent
                    );

                    yield Ack {
                        success: true,
                        message: "CPU metric received".into(),
                    };
                }

                if let Some(memory) = msg.memory {
                    let used_gb = memory.used_bytes as f64 / 1024_f64.powf(3.0);
                    let total_gb = memory.total_bytes as f64 / 1024_f64.powf(3.0);
                    let free_gb = total_gb - used_gb;
                    let percent = if memory.total_bytes > 0 {
                        (memory.used_bytes as f64 / memory.total_bytes as f64) * 100.0
                    } else {
                        0.0
                    };

                    println!(
                        "[{}] Memory Usage: used = {:.2} GB / total = {:.2} GB ({:.2}%) / free = {:.2} GB",
                        msg.agent_id,
                        used_gb,
                        total_gb,
                        percent,
                        free_gb
                    );

                    yield Ack {
                        success: true,
                        message: "Memory metric received".into(),
                    };
                }
            }
        };

        Ok(Response::new(Box::pin(output) as Self::StreamMetricsStream))
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let addr = "[::1]:50052".parse()?;
    let svc = MetricsServer::default();

    println!("MetricsService server listening on {}", addr);

    Server::builder()
        .add_service(MetricsServiceServer::new(svc))
        .serve(addr)
        .await?;

    Ok(())
}
