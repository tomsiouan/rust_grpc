use async_stream::stream;
use metrics::metrics_service_client::MetricsServiceClient;
use metrics::{AgentMessage, CpuMetric, MemoryMetric, SystemInfo};
use std::time::{SystemTime, UNIX_EPOCH};
use sysinfo::System;

pub mod metrics {
    tonic::include_proto!("metrics");
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let refresh_interval = std::time::Duration::from_secs(1);

    let mut client = MetricsServiceClient::connect("http://[::1]:50052").await?;

    let mut sys = System::new_all();

    let system_info = SystemInfo {
        name: System::name().ok_or_else(|| anyhow::anyhow!("missing system name"))?,
        kernel_version: System::kernel_version()
            .ok_or_else(|| anyhow::anyhow!("missing kernel version"))?,
        os_version: System::os_version().ok_or_else(|| anyhow::anyhow!("missing os version"))?,
        host_name: System::host_name().ok_or_else(|| anyhow::anyhow!("missing host name"))?,
    };

    let ack = client.send_system_info(system_info).await?.into_inner();
    println!("System info acknowledged: {:?}", ack);

    let outbound = stream! {
        loop {
            sys.refresh_all();

            let cpu_usage = sys.global_cpu_usage();
            let total_memory = sys.total_memory();
            let used_memory = sys.used_memory();

            let ts = match SystemTime::now().duration_since(UNIX_EPOCH) {
                Ok(d) => d.as_secs(),
                Err(_) => 0,
            };

            yield AgentMessage {
                agent_id: "agent-01".into(),
                cpu: Some(CpuMetric {
                    usage_percent: cpu_usage as f64,
                    timestamp: ts,
                }),
                memory: Some(MemoryMetric {
                    used_bytes: used_memory as u64,
                    total_bytes: total_memory as u64,
                    timestamp: ts,
                }),

            };

            tokio::time::sleep(refresh_interval).await;
        }
    };

    let mut response_stream = client.stream_metrics(outbound).await?.into_inner();

    while let Some(ack) = response_stream.message().await? {
        println!("{:?}", ack);
    }

    Ok(())
}
