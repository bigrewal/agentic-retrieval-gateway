use axum::{
    Json, Router,
    extract::{Multipart, Path, State},
    response::sse::{Event, Sse},
    routing::{get, post},
};

use crate::rag::build_rag_messages;
use common::embeddings::EmbeddingProvider;
use futures::StreamExt;
use llm_orchestrator::LLMProvider;
use protos::agentic_retrieval::{IngestDocumentRequest, RetrievalRequest};
use retriever::retrieve_service::retrieve;
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, Row};
use std::sync::Arc;
use tokio::sync::mpsc;
use tower_http::cors::CorsLayer;
use uuid::Uuid;

pub struct AppState {
    pub pool: Arc<PgPool>,
    pub embedder: Arc<dyn EmbeddingProvider>,
    pub llm_provider: Arc<dyn LLMProvider>,
    pub tx: Arc<mpsc::Sender<(Uuid, IngestDocumentRequest)>>,
    pub rag_top_k: i32,
}

#[derive(Deserialize)]
pub struct RetrieveBody {
    pub query: String,
    pub top_k: i32,
}

#[derive(Serialize)]
pub struct ChunkResponse {
    pub chunk_id: i32,
    pub text: String,
    pub score: f32,
    pub source: String,
}

#[derive(Deserialize)]
pub struct ChatBody {
    pub conversation_id: String,
    pub message: String,
    #[serde(default)]
    pub top_k: Option<i32>,
    #[serde(default)]
    pub filters: std::collections::HashMap<String, String>,
}

#[derive(Serialize)]
pub struct JobIdResponse {
    pub job_id: String,
}

#[derive(Serialize)]
pub struct JobStatusResponse {
    pub status: String,
    pub error_message: Option<String>,
}

async fn ingest_handler(
    State(state): State<Arc<AppState>>,
    mut multipart: Multipart,
) -> Result<Json<JobIdResponse>, (axum::http::StatusCode, String)> {
    let mut filename = String::new();
    let mut document_bytes = Vec::new();

    while let Some(field) = multipart.next_field().await.map_err(|e| {
        (
            axum::http::StatusCode::BAD_REQUEST,
            format!("Multipart error: {}", e),
        )
    })? {
        let name = field.name().unwrap_or("").to_string();
        if name == "file" {
            filename = field.file_name().unwrap_or("upload").to_string();
            document_bytes = field
                .bytes()
                .await
                .map_err(|e| {
                    (
                        axum::http::StatusCode::BAD_REQUEST,
                        format!("Read error: {}", e),
                    )
                })?
                .to_vec();
        }
    }

    let document_id = Uuid::new_v4();

    sqlx::query("INSERT INTO documents (id, filename, status) VALUES ($1, $2, 'pending')")
        .bind(document_id)
        .bind(&filename)
        .execute(state.pool.as_ref())
        .await
        .map_err(|e| {
            (
                axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                format!("DB error: {}", e),
            )
        })?;

    sqlx::query("INSERT INTO jobs (id, document_id, status) VALUES ($1, $2, 'pending')")
        .bind(Uuid::new_v4())
        .bind(document_id)
        .execute(state.pool.as_ref())
        .await
        .map_err(|e| {
            (
                axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                format!("DB error: {}", e),
            )
        })?;

    let req = IngestDocumentRequest {
        document: document_bytes,
        filename,
        metadata: Default::default(),
    };

    let _ = state.tx.send((document_id, req)).await;

    Ok(Json(JobIdResponse {
        job_id: document_id.to_string(),
    }))
}

async fn job_status_handler(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<Json<JobStatusResponse>, (axum::http::StatusCode, String)> {
    let uuid = Uuid::parse_str(&id).map_err(|e| {
        (
            axum::http::StatusCode::BAD_REQUEST,
            format!("Invalid ID: {}", e),
        )
    })?;

    let row = sqlx::query("SELECT status, error_message FROM jobs WHERE document_id = $1")
        .bind(uuid)
        .fetch_one(state.pool.as_ref())
        .await
        .map_err(|e| {
            (
                axum::http::StatusCode::NOT_FOUND,
                format!("Not found: {}", e),
            )
        })?;

    let status: String = row.get("status");
    let error_message: Option<String> = row.get("error_message");
    Ok(Json(JobStatusResponse {
        status,
        error_message,
    }))
}

async fn retrieve_handler(
    State(state): State<Arc<AppState>>,
    Json(body): Json<RetrieveBody>,
) -> Result<Json<Vec<ChunkResponse>>, (axum::http::StatusCode, String)> {
    let req = RetrievalRequest {
        query: body.query,
        top_k: body.top_k,
        filters: Default::default(),
    };

    let chunks = retrieve(&req, state.embedder.as_ref(), state.pool.as_ref())
        .await
        .map_err(|e| {
            (
                axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                format!("Retrieval error: {}", e),
            )
        })?;

    let response: Vec<ChunkResponse> = chunks
        .iter()
        .map(|c| ChunkResponse {
            chunk_id: c.chunk_id,
            text: c.text.clone(),
            score: c.score,
            source: c.source.clone(),
        })
        .collect();

    Ok(Json(response))
}

async fn chat_handler(
    State(state): State<Arc<AppState>>,
    Json(body): Json<ChatBody>,
) -> Result<
    Sse<impl futures::Stream<Item = Result<Event, axum::Error>>>,
    (axum::http::StatusCode, String),
> {
    let req = RetrievalRequest {
        query: body.message.clone(),
        top_k: body.top_k.unwrap_or(state.rag_top_k),
        filters: body.filters,
    };

    let chunks = retrieve(&req, state.embedder.as_ref(), state.pool.as_ref())
        .await
        .map_err(|e| {
            (
                axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                format!("Retrieval error: {}", e),
            )
        })?;

    let messages = build_rag_messages(body.conversation_id, body.message, &chunks);

    let stream = state.llm_provider.generate(messages).await.map_err(|e| {
        (
            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            format!("LLM error: {}", e),
        )
    })?;

    let sse_stream = stream.map(|result| match result {
        Ok(token) => Ok(Event::default().data(token)),
        Err(e) => Ok(Event::default().data(format!("[error] {}", e))),
    });

    Ok(Sse::new(sse_stream))
}

pub fn create_router(state: Arc<AppState>) -> Router {
    let cors = CorsLayer::permissive();

    let api = Router::new()
        .route("/ingest", post(ingest_handler))
        .route("/retrieve", post(retrieve_handler))
        .route("/chat", post(chat_handler))
        .route("/jobs/{job_id}", get(job_status_handler))
        .with_state(state);

    Router::new().nest("/api", api).layer(cors)
}
