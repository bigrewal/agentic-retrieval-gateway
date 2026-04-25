use common::{embeddings::EmbeddingProvider, error::AppError};
use protos::agentic_retrieval::{Chunk, RetrievalRequest};
use sqlx::{Pool, Postgres, QueryBuilder, Row};
use uuid::Uuid;

pub async fn retrieve(
    query: &RetrievalRequest,
    embedding_provider: &dyn EmbeddingProvider,
    pg_pool: &Pool<Postgres>,
) -> Result<Vec<Chunk>, AppError> {
    let top_k = query.top_k.clamp(1, 50);
    let embedding_vec = embedding_provider
        .embed_batch(&[query.query.as_str()])
        .await?;

    let embedding = embedding_vec.first().ok_or(AppError::Internal(
        "Failed to generate embedding".to_string(),
    ))?;

    let query_embedding = pgvector::Vector::from(embedding.clone());
    let mut builder = QueryBuilder::<Postgres>::new(
        "SELECT id, document_id, chunk_index, text, 1 - (embedding <=> ",
    );
    builder.push_bind(query_embedding.clone());
    builder.push("::vector) as score FROM chunks");

    if let Some(document_id) = query.filters.get("document_id") {
        let document_id = Uuid::parse_str(document_id)
            .map_err(|e| AppError::Internal(format!("Invalid document_id filter: {}", e)))?;
        builder.push(" WHERE document_id = ");
        builder.push_bind(document_id);
    }

    builder.push(" ORDER BY embedding <=> ");
    builder.push_bind(query_embedding);
    builder.push("::vector LIMIT ");
    builder.push_bind(top_k as i64);

    let rows = builder.build().fetch_all(pg_pool).await.map_err(|e| {
        tracing::error!(error = %e, "Database query failed during vector similarity search");
        AppError::Database(e)
    })?;

    let chunks: Vec<Chunk> = rows
        .into_iter()
        .map(|row| Chunk {
            chunk_id: row.get::<i32, _>("chunk_index"),
            score: row.get::<f64, _>("score") as f32,
            source: row.get::<uuid::Uuid, _>("document_id").to_string(),
            text: row.get("text"),
        })
        .collect();

    Ok(chunks)
}
