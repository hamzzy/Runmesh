use once_cell::sync::Lazy;
use prometheus::{
    register_counter_vec, register_gauge, register_histogram_vec, CounterVec, Encoder, Gauge,
    HistogramVec, TextEncoder,
};

/// Per-operation counters labelled by runtime_class and tenant_id.
pub static SANDBOX_CREATE_TOTAL: Lazy<CounterVec> = Lazy::new(|| {
    register_counter_vec!(
        "node_agent_sandbox_create_total",
        "Total sandboxes created by this node agent",
        &["runtime_class", "tenant_id"]
    )
    .expect("metric registration failed")
});

pub static SANDBOX_DESTROY_TOTAL: Lazy<CounterVec> = Lazy::new(|| {
    register_counter_vec!(
        "node_agent_sandbox_destroy_total",
        "Total sandboxes destroyed by this node agent",
        &["runtime_class"]
    )
    .expect("metric registration failed")
});

/// Startup latency histogram (seconds) from CreateSandbox call to task running.
pub static SANDBOX_STARTUP_SECONDS: Lazy<HistogramVec> = Lazy::new(|| {
    register_histogram_vec!(
        "node_agent_sandbox_startup_seconds",
        "Sandbox startup duration in seconds",
        &["runtime_class"],
        vec![0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.0, 5.0]
    )
    .expect("metric registration failed")
});

/// Image pull duration histogram.
pub static IMAGE_PULL_SECONDS: Lazy<HistogramVec> = Lazy::new(|| {
    register_histogram_vec!(
        "node_agent_image_pull_seconds",
        "Image pull duration in seconds",
        &["image"],
        vec![0.5, 1.0, 2.0, 5.0, 10.0, 30.0, 60.0]
    )
    .expect("metric registration failed")
});

/// Active sandbox gauge on this node.
pub static SANDBOX_ACTIVE: Lazy<Gauge> = Lazy::new(|| {
    register_gauge!(
        "node_agent_sandbox_active",
        "Number of currently running sandboxes on this node"
    )
    .expect("metric registration failed")
});

/// Warm pool sandbox gauge on this node.
pub static WARM_POOL_SIZE: Lazy<Gauge> = Lazy::new(|| {
    register_gauge!(
        "node_agent_warm_pool_size",
        "Number of warm (frozen) sandboxes on this node"
    )
    .expect("metric registration failed")
});

/// Render all registered metrics in Prometheus text format.
pub fn render_metrics() -> anyhow::Result<String> {
    let encoder = TextEncoder::new();
    let metric_families = prometheus::gather();
    let mut buffer = Vec::new();
    encoder.encode(&metric_families, &mut buffer)?;
    Ok(String::from_utf8(buffer)?)
}
