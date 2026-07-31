use axum::{
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::fmt::Display;
use uuid::Uuid;

#[derive(Debug, Serialize, Deserialize, Clone)]
pub enum MessageState {
    Pending,
    Inflight,
    Acked,
    Dead,
}

impl Display for MessageState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            MessageState::Pending => write!(f, "pending"),
            MessageState::Inflight => write!(f, "inflight"),
            MessageState::Acked => write!(f, "acked"),
            MessageState::Dead => write!(f, "dead"),
        }
    }
}

impl TryFrom<&str> for MessageState {
    type Error = String;

    fn try_from(s: &str) -> Result<Self, Self::Error> {
        match s {
            "pending" => Ok(MessageState::Pending),
            "inflight" => Ok(MessageState::Inflight),
            "acked" => Ok(MessageState::Acked),
            "dead" => Ok(MessageState::Dead),
            _ => Err(format!("unknown message state: {}", s)),
        }
    }
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct Message {
    pub id: Uuid,
    pub topic: String,
    pub payload: serde_json::Value,
    pub state: MessageState,
    pub enqueued_at: i64,
    pub inflight_at: Option<i64>,
    pub ack_deadline: Option<i64>,
    pub attempts: i64,
    pub consumer_id: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct PublishRequest {
    pub payload: serde_json::Value,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct PublishResponse {
    pub id: Uuid,
    pub topic: String,
    pub enqueued_at: i64,
}

#[derive(Debug, thiserror::Error)]
pub enum AppError {
    #[error("database error: {0}")]
    Database(#[from] sqlx::Error),
    #[error("not found")]
    NotFound,
    #[error("invalid state: {0}")]
    InvalidState(String),
}

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        let (status, message) = match &self {
            AppError::Database(_) => (StatusCode::INTERNAL_SERVER_ERROR, self.to_string()),
            AppError::NotFound => (StatusCode::NOT_FOUND, self.to_string()),
            AppError::InvalidState(_) => (StatusCode::BAD_REQUEST, self.to_string()),
        };
        (status, Json(json!({ "error": message }))).into_response()
    }
}
