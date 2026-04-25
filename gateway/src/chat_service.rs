use crate::rag::build_rag_messages;
use common::embeddings::EmbeddingProvider;
use futures::Stream;
use futures::StreamExt;
use llm_orchestrator::LLMProvider;
use protos::agentic_retrieval::RetrievalRequest;
use protos::agentic_retrieval::{ChatMessage, ChatResponse, chat_service_server::ChatService};
use retriever::retrieve_service::retrieve;
use sqlx::{Pool, Postgres};
use std::{pin::Pin, sync::Arc};
use tonic::{Request, Response, Status};

type TokenStream = Pin<Box<dyn Stream<Item = Result<ChatResponse, Status>> + Send>>;

pub struct MyChatService {
    pub llm_provider: Arc<dyn LLMProvider>,
    pub embedding_provider: Arc<dyn EmbeddingProvider>,
    pub pg_pool: Arc<Pool<Postgres>>,
    pub rag_top_k: i32,
}

#[tonic::async_trait]
impl ChatService for MyChatService {
    type ChatStreamStream = TokenStream;

    #[tracing::instrument(skip(self, request))]
    async fn chat_stream(
        &self,
        request: Request<ChatMessage>,
    ) -> std::result::Result<Response<Self::ChatStreamStream>, Status> {
        let req: ChatMessage = request.into_inner();
        let conversation_id = req.conversation_id.clone();
        let retrieval_request = RetrievalRequest {
            query: req.user_message.clone(),
            top_k: self.rag_top_k,
            filters: Default::default(),
        };
        let chunks = retrieve(
            &retrieval_request,
            self.embedding_provider.as_ref(),
            self.pg_pool.as_ref(),
        )
        .await?;
        let messages = build_rag_messages(req.conversation_id, req.user_message, &chunks);
        let stream = self
            .llm_provider
            .generate(messages)
            .await
            .map_err(|e| Status::internal(format!("LLM generation error: {}", e)))?;

        let response_stream = stream.map(move |token_result| {
            token_result
                .map(|token| ChatResponse {
                    conversation_id: conversation_id.clone(),
                    token,
                })
                .map_err(|e| Status::internal(format!("Stream error: {}", e)))
        });

        Ok(Response::new(Box::pin(response_stream)))
    }
}
