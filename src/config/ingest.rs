use laravel::config::Section;

#[derive(Debug, Clone, Section)]
pub struct Ingest {
    #[env("HTTP_METRICS_PORT", default = 9100)]
    pub metrics_port: u16,

    #[env("REDIS_STREAM_KEY", default = "ingest:jobs")]
    pub redis_stream_key: String,

    #[env("REDIS_CONSUMER_GROUP", default = "iron_workers")]
    pub redis_consumer_group: String,

    #[env("REDIS_CONSUMER_NAME", default = "worker_node_01")]
    pub redis_consumer_name: String,

    #[env("REDIS_BLOCK_MS", default = 2000)]
    pub redis_block_ms: u64,

    #[env("REDIS_CLAIM_IDLE_MS", default = 60000)]
    pub redis_claim_idle_ms: u64,

    #[env("DEFAULT_CHUNK_SIZE", default = 5000)]
    pub default_chunk_size: usize,

    #[env("MAX_CONCURRENT_JOBS", default = 2)]
    pub max_concurrent_jobs: usize,

    #[env("INGEST_IO_BUFFER_BYTES", default = 8_388_608)]
    pub io_buffer_bytes: usize,

    #[env("AWS_ENDPOINT_URL")]
    pub aws_endpoint_url: Option<String>,

    #[env("AWS_S3_FORCE_PATH_STYLE", default = false)]
    pub aws_s3_force_path_style: bool,
}
