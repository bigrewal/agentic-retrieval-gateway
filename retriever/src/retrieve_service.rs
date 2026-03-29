use protos::agentic_retrieval::{Chunk, RetrievalRequest};
use common::{embeddings::EmbeddingProvider, error::AppError};
use sqlx::{Pool, Postgres, Row};


pub async fn retrieve(query: &RetrievalRequest, embedding_provider: &dyn EmbeddingProvider, pg_pool: &Pool<Postgres>) -> Result<Vec<Chunk>, AppError> {
    let embedding_vec = embedding_provider
            .embed_batch(&[query.query.as_str()])
            .await?;
    
    let embedding = embedding_vec
        .first()
        .ok_or(AppError::Internal("Failed to generate embedding".to_string()))?;

    // query contains query, top_k, and optional filters
    // We need set the limit based on the top_k value in the request
    // We also need to check if filters contains a document_id and if so, we need to add a WHERE clause to the query
    let rows = sqlx::query(
        "SELECT id, document_id, chunk_index, text, 1 - (embedding <=> $1::vector) as score
         FROM chunks
         ORDER BY embedding <=> $1::vector
         LIMIT $2"
    )
    .bind(pgvector::Vector::from(embedding.clone()))
    .bind(query.top_k as i64)
    .fetch_all(pg_pool)
    .await
    .map_err(|e| {
        tracing::error!(error = %e, "Database query failed during vector similarity search");
        AppError::Database(e)
    })?;

    let chunks: Vec<Chunk> = rows.into_iter().map(|row| {
        Chunk {
            chunk_id: row.get::<i32, _>("chunk_index"),
            score: row.get::<f64, _>("score") as f32,
            source: row.get::<uuid::Uuid, _>("document_id").to_string(),
            text: row.get("text"),
        }
    }).collect();

    Ok(chunks)
}