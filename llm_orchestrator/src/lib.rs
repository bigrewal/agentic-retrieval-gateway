pub mod xai_grok;

use protos::agentic_retrieval::ChatMessage;
use common::error::AppError;
use futures::stream::Stream;
use std::pin::Pin;

pub type ChatStream = Pin<Box<dyn Stream<Item = Result<String, String>> + Send>>;

#[async_trait::async_trait]
pub trait LLMProvider: Send + Sync {
    async fn generate(&self, messages: Vec<ChatMessage>) -> Result<ChatStream, AppError>;
}
