mod chat_service;
mod ingester_service;
mod middleware;
mod rag;
mod rest_api;
mod retrieval_service;

use chat_service::MyChatService;
use ingester::openai_embedder::OpenAIEmbedder;
use ingester_service::MyIngestService;
use protos::agentic_retrieval::{
    HealthCheckRequest, HealthCheckResponse,
    chat_service_server::ChatServiceServer,
    health_check_response::ServingStatus,
    health_server::{Health, HealthServer},
    ingest_service_server::IngestServiceServer,
    retrieval_service_server::RetrievalServiceServer,
};
use retrieval_service::MyRetrievalService;
use sqlx::postgres::PgPoolOptions;
use std::env;
use std::sync::Arc;

use tokio::sync::{Semaphore, mpsc};
use tonic::{Request, Response, Status};

use std::time::Duration;
use tower::{buffer::BufferLayer, limit::RateLimitLayer, timeout::TimeoutLayer};

use opentelemetry::trace::TracerProvider;
use opentelemetry_otlp::{SpanExporter, WithExportConfig};
use opentelemetry_sdk::trace::SdkTracerProvider;
use tracing_subscriber::{filter::LevelFilter, layer::SubscriberExt, util::SubscriberInitExt};

use middleware::intercept;

pub struct HealthService;

#[tonic::async_trait]
impl Health for HealthService {
    async fn check(
        &self,
        request: Request<HealthCheckRequest>,
    ) -> Result<Response<HealthCheckResponse>, Status> {
        let _ = request.into_inner().service;
        Ok(Response::new(HealthCheckResponse {
            status: ServingStatus::Serving as i32,
        }))
    }
}

#[tokio::main]
async fn main() {
    let endpoint = env::var("OTEL_EXPORTER_OTLP_ENDPOINT")
        .unwrap_or_else(|_| "http://localhost:4317".to_string());

    let exporter = SpanExporter::builder()
        .with_tonic()
        .with_endpoint(endpoint)
        .build()
        .expect("Failed to create OTLP exporter");

    let provider = SdkTracerProvider::builder()
        .with_batch_exporter(exporter)
        .build();

    let tracer = provider.tracer("gateway");
    let telemetry_layer = tracing_opentelemetry::layer().with_tracer(tracer);

    tracing_subscriber::registry()
        .with(LevelFilter::INFO)
        .with(tracing_subscriber::fmt::layer()) // console output
        .with(telemetry_layer) // sends to Jaeger
        .init();

    let ingest_queue_size = env::var("INGEST_QUEUE_SIZE")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(128);
    let ingest_workers = env::var("INGEST_WORKERS")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(4)
        .max(1);
    let db_max_connections = env::var("DB_MAX_CONNECTIONS")
        .ok()
        .and_then(|v| v.parse::<u32>().ok())
        .unwrap_or(20);
    let rag_top_k = env::var("RAG_TOP_K")
        .ok()
        .and_then(|v| v.parse::<i32>().ok())
        .unwrap_or(5)
        .clamp(1, 50);

    let (tx, mut rx) = mpsc::channel(ingest_queue_size);

    let database_url: String = env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://postgres:dev@localhost:5432/agentic_retrieval".to_string());

    let pool = Arc::new(
        PgPoolOptions::new()
            .max_connections(db_max_connections)
            .connect(&database_url)
            .await
            .unwrap(),
    );

    sqlx::migrate!("../common/migrations")
        .run(pool.as_ref())
        .await
        .expect("Failed to run migrations");

    let api_key = env::var("LLM_API_KEY").expect("LLM_API_KEY must be set");
    let llm_model = env::var("AI_MODEL").expect("AI_MODEL env variable is not provided");

    let ollama_model = env::var("OLLAMA_MODEL").unwrap_or_else(|_| "nomic-embed-text".to_string());
    let ollama_host =
        env::var("OLLAMA_HOST").unwrap_or_else(|_| "http://localhost:11434".to_string());
    let embedder = Arc::new(OpenAIEmbedder::new_ollama(ollama_model, ollama_host));

    let addr = "0.0.0.0:50051"
        .parse()
        .expect("Invalid gRPC listen address");
    let health_service = HealthService;

    let llm_provider = Arc::new(llm_orchestrator::xai_grok::XaiGrok::new(
        api_key.clone(),
        llm_model.clone(),
    ));

    let chat_service = MyChatService {
        llm_provider: llm_provider.clone(),
        embedding_provider: embedder.clone(),
        pg_pool: pool.clone(),
        rag_top_k,
    };

    tracing::info!("Starting gRPC server on {}", addr);

    let ingester_for_worker = MyIngestService {
        pool: pool.clone(),
        storage_dir: "./storage".to_string(),
        embedder: embedder.clone(),
        tx: Arc::new(tx.clone()),
    };

    let ingester_worker = tokio::spawn(async move {
        let permits = Arc::new(Semaphore::new(ingest_workers));
        while let Some((document_id, req)) = rx.recv().await {
            tracing::info!("Received document {} for ingestion", document_id);
            let permit = permits.clone().acquire_owned().await;
            let ingester = ingester_for_worker.clone();
            tokio::spawn(async move {
                let Ok(_permit) = permit else {
                    tracing::error!("Ingestion worker semaphore closed");
                    return;
                };
                ingester.background_ingester(req, document_id).await;
            });
        }
    });

    let app_state = Arc::new(rest_api::AppState {
        pool: pool.clone(),
        embedder: embedder.clone(),
        tx: Arc::new(tx.clone()),
        llm_provider: llm_provider.clone(),
        rag_top_k,
    });

    let rest_api_handle = tokio::spawn(async move {
        let rest_api_router = rest_api::create_router(app_state.clone());
        let listener = tokio::net::TcpListener::bind("0.0.0.0:3000").await.unwrap();
        tracing::info!("Starting REST API on 0.0.0.0:3000");
        axum::serve(listener, rest_api_router).await.unwrap();
    });

    let grpc_server = tonic::transport::Server::builder()
        .layer(BufferLayer::new(1024))
        .layer(TimeoutLayer::new(Duration::from_secs(30)))
        .layer(RateLimitLayer::new(100, Duration::from_secs(1)))
        .add_service(HealthServer::with_interceptor(health_service, intercept))
        .add_service(IngestServiceServer::with_interceptor(
            MyIngestService {
                pool: pool.clone(),
                storage_dir: "./storage".to_string(),
                embedder: embedder.clone(),
                tx: Arc::new(tx.clone()),
            },
            intercept,
        ))
        .add_service(RetrievalServiceServer::with_interceptor(
            MyRetrievalService {
                embedding_provider: embedder.clone(),
                pg_pool: pool.clone(),
            },
            intercept,
        ))
        .add_service(ChatServiceServer::with_interceptor(chat_service, intercept))
        .serve(addr);

    tokio::select! {
        result = grpc_server => {
            tracing::error!("gRPC server exited: {:?}", result);
        }
        result = ingester_worker => {
            tracing::error!("Background ingester exited: {:?}", result);
        }
        result = rest_api_handle => {
            tracing::error!("REST API exited: {:?}", result);
        }
    }

    provider.shutdown().ok();
}
