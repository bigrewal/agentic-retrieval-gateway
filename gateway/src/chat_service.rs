use protos::agentic_retrieval::{
    chat_service_server::ChatService,
    ChatMessage,
    ChatResponse,
};
use llm_orchestrator::{LLMProvider};
use tonic::{Request, Response, Status};
use futures::Stream;
use std::{pin::Pin, sync::Arc};
use futures::StreamExt;

type TokenStream = Pin<Box<dyn Stream<Item = Result<ChatResponse, Status>> + Send>>;

pub struct MyChatService {
    pub llm_provider: Arc<dyn LLMProvider>,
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
        let messages = vec![req]; // Convert the incoming request to a vector of ChatMessage
        let stream = self.llm_provider.generate(messages).await.map_err(|e| Status::internal(format!("LLM generation error: {}", e)))?;
        

        let response_stream = stream.map(move |token_result| {
            token_result
                .map(|token| ChatResponse { conversation_id: conversation_id.clone(), token })
                .map_err(|e| Status::internal(format!("Stream error: {}", e)))
        });

        Ok(Response::new(Box::pin(response_stream)))
    }
}
