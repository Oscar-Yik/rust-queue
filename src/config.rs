#[derive(Debug, Clone)]
pub struct Config {
    pub port: u16,
    pub db_path: String,
    pub ack_timeout_ms: u64,
    pub max_attempts: i64,
}

impl Config {
    pub fn from_env() -> Self {
        Self {
            port: std::env::var("QUEUE_PORT")
                .unwrap_or_else(|_| "7400".to_string())
                .parse::<u16>()
                .unwrap_or(7400),

            db_path: std::env::var("QUEUE_DB_PATH")
                .unwrap_or_else(|_| "queue.db".to_string()),

            ack_timeout_ms: std::env::var("QUEUE_ACK_TIMEOUT_MS")
                .unwrap_or_else(|_| "30000".to_string())
                .parse::<u64>()
                .unwrap_or(30000),

            max_attempts: std::env::var("QUEUE_MAX_ATTEMPTS")
                .unwrap_or_else(|_| "3".to_string())
                .parse::<i64>()
                .unwrap_or(3),
        }
    }
}