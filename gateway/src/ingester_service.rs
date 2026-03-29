use common::embeddings::EmbeddingProvider;
use protos::agentic_retrieval::{
    ingest_service_server::IngestService,
    IngestDocumentRequest,
    IngestDocumentResponse,
    GetJobStatusRequest,
    GetJobStatusResponse,
    get_job_status_response::JobStatus,
};
use ingester::{save_document, RecursiveCharSplitter, Chunker};
use sqlx::{PgPool, Row};
use uuid::Uuid;
use pgvector::Vector;
use std::sync::Arc;
use tracing::Instrument;

pub struct MyIngestService {
    pub pool: Arc<PgPool>,
    pub storage_dir: String,
    pub embedder: Arc<dyn EmbeddingProvider>,
    pub tx: Arc<tokio::sync::mpsc::Sender<(Uuid, IngestDocumentRequest)>>,
}

#[tonic::async_trait]
impl IngestService for MyIngestService {

    #[tracing::instrument(skip(self, request), fields(document_id))]
    async fn ingest_document(
        &self,
        request: tonic::Request<IngestDocumentRequest>,
    ) -> Result<tonic::Response<IngestDocumentResponse>, tonic::Status> {
        let document_id = Uuid::new_v4();
        let req = request.into_inner();

        // Insert the document
        sqlx::query(
            "INSERT INTO documents (id, filename, status) VALUES ($1, $2, 'pending')"
        )
        .bind(document_id)
        .bind(&req.filename)
        .execute(self.pool.as_ref())
        .await
        .map_err(|e| tonic::Status::internal(format!("Failed to create document: {}", e)))?;

        sqlx::query(
            "INSERT INTO jobs (id, document_id, status) VALUES ($1, $2, 'pending')"
        )
        .bind(Uuid::new_v4())
        .bind(document_id)
        .execute(self.pool.as_ref())
        .await
        .map_err(|e| tonic::Status::internal(format!("Failed to create job: {}", e)))?;

        let _ = self.tx.send((document_id, req)).await;
        
        Ok(tonic::Response::new(IngestDocumentResponse {
            job_id: document_id.to_string(),
        }))
    }

    #[tracing::instrument(skip(self, request))]
    async fn get_job_status(
            &self,
            request: tonic::Request<GetJobStatusRequest>,
        ) -> std::result::Result<
            tonic::Response<GetJobStatusResponse>,
            tonic::Status> {

                // Get document ID from request
                let job_id = request.into_inner().job_id;

                // Query database for document status
                let row = sqlx::query(
                    "SELECT status FROM jobs WHERE id = $1"
                )
                .bind(Uuid::parse_str(&job_id).map_err(|e| tonic::Status::invalid_argument(format!("Invalid job ID: {}", e)))?)
                .fetch_one(self.pool.as_ref())
                .await                
                .map_err(|e| tonic::Status::internal(format!("Failed to query job status: {}", e)))?;

                Ok(tonic::Response::new(GetJobStatusResponse {
                    status: match row.get::<String, _>("status").as_str() {
                        "pending" => JobStatus::Pending as i32,
                        "processing" => JobStatus::InProgress as i32,
                        "completed" => JobStatus::Completed as i32,
                        _ => JobStatus::Unknown as i32,
                    },
                    ..Default::default()
                }))
            }
}

// async worker function to process documents in the background (not fully implemented here)
impl MyIngestService {

    #[tracing::instrument(skip(self, req), fields(%document_id))]
    pub async fn background_ingester(&self, req: IngestDocumentRequest, document_id: Uuid) {
        // 1. Update job status to processing
        let update_job_result = async {
            sqlx::query("UPDATE jobs SET status = 'processing' WHERE document_id = $1")
                .bind(document_id)
                .execute(self.pool.as_ref())
                .await
        }
        .instrument(tracing::info_span!("update_job_status", status = "processing"))
        .await;

        if let Err(e) = update_job_result {
            tracing::error!(error = %e, %document_id, "Failed to update job status to processing");
            return;
        }

        // 2. Save raw bytes to disk
        let save_result = async {
            save_document(&self.storage_dir, document_id, &req.filename, &req.document)
                .await
        }
        .instrument(tracing::info_span!("save_document", filename = %req.filename))
        .await;

        if let Err(e) = save_result {
            tracing::error!(error = %e, %document_id, "Failed to save document to disk");
            return;
        }

        // 3. Extract text (assume UTF-8 for now)
        let text = match String::from_utf8(req.document) {
            Ok(t) => t,
            Err(e) => {
                tracing::error!(error = %e, %document_id, "Document is not valid UTF-8");
                return;
            }
        };

        // 4. Chunk the text
        let chunks = {
            let _span = tracing::info_span!("chunk_text").entered();
            let splitter = RecursiveCharSplitter::new(512, 50);
            splitter.chunk(&text)
        };
        tracing::info!(chunk_count = chunks.len(), "Chunked text");

        // 5. Embed chunks
        let embeddings = async {
            self.embedder.embed_batch(&chunks.iter().map(|c| c.text.as_str()).collect::<Vec<_>>())
                .await
        }
        .instrument(tracing::info_span!("embed_chunks", chunk_count = chunks.len()))
        .await;

        let embeddings = match embeddings {
            Ok(e) => e,
            Err(e) => {
                tracing::error!(error = %e, %document_id, "Embedding failed");
                return;
            }
        };

        // 6. Insert all chunks
        for (i, chunk) in chunks.iter().enumerate() {
            if let Err(e) = sqlx::query(
                "INSERT INTO chunks (id, document_id, chunk_index, text, char_offset, embedding) VALUES ($1, $2, $3, $4, $5, $6::vector)"
            )
            .bind(Uuid::new_v4())
            .bind(document_id)
            .bind(chunk.chunk_index as i32)
            .bind(&chunk.text)
            .bind(chunk.char_offset as i32)
            .bind(Vector::from(embeddings[i].clone()))
            .execute(self.pool.as_ref())
            .await {
                tracing::error!(error = %e, %document_id, chunk_index = chunk.chunk_index, "Failed to insert chunk into database");
                return;
            }
        }

        // 7. Update the job status to completed
        let update_completed_result = async {
            sqlx::query("UPDATE jobs SET status = 'completed' WHERE document_id = $1")
                .bind(document_id)
                .execute(self.pool.as_ref())
                .await
        }
        .instrument(tracing::info_span!("update_job_status", status = "completed"))
        .await;

        if let Err(e) = update_completed_result {
            tracing::error!(error = %e, %document_id, "Failed to update job status to completed");
            return;
        }

        tracing::info!(
            document_id = %document_id,
            filename = %req.filename,
            chunk_count = chunks.len(),
            "Background Ingester: Document ingested successfully"
        );
    }
}
