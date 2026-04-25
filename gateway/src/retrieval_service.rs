use protos::agentic_retrieval::{
    retrieval_service_server::RetrievalService,
    RetrievalRequest,
    RetrievalResponse,
};

use tonic::{Request, Response, Status};
use std::result::Result;
use common::embeddings::EmbeddingProvider;
use sqlx::{Pool, Postgres};

use std::sync::Arc;
use retriever::retrieve_service::retrieve;

pub struct MyRetrievalService {
    pub embedding_provider: Arc<dyn EmbeddingProvider>,
    pub pg_pool: Arc<Pool<Postgres>>
}

#[tonic::async_trait]
impl RetrievalService for MyRetrievalService {

    #[tracing::instrument(skip(self, request))]
    async fn retrieve(&self, request: Request<RetrievalRequest>) -> Result<Response<RetrievalResponse>, Status> {
        // async fn retrieve(query: &RetrievalRequest, embedding_provider: &dyn EmbeddingProvider, pg_pool: &Pool<Postgres>) -> Result<Vec<Chunk>, AppError>
        
        let chunks = retrieve(&request.into_inner(), self.embedding_provider.as_ref(), self.pg_pool.as_ref())
            .await?;

        Ok(Response::new(RetrievalResponse { chunks }))
    }
}
