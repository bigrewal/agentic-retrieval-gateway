use crate::{ChatStream, LLMProvider};
use common::error::AppError;
use futures::StreamExt;
use protos::agentic_retrieval::ChatMessage;
use reqwest::Client;
use tokio_stream::wrappers::ReceiverStream;

pub struct XaiGrok {
    client: Client,
    pub api_key: String,
    pub model: String,
}

impl XaiGrok {
    pub fn new(api_key: String, model: String) -> Self {
        Self {
            client: Client::new(),
            api_key,
            model,
        }
    }
}

#[derive(serde::Deserialize)]
struct Delta {
    content: Option<String>,
}

#[derive(serde::Deserialize)]
struct Choice {
    delta: Delta,
}

#[derive(serde::Deserialize)]
struct StreamChunk {
    choices: Vec<Choice>,
}

#[async_trait::async_trait]
impl LLMProvider for XaiGrok {
    async fn generate(&self, messages: Vec<ChatMessage>) -> Result<ChatStream, AppError> {
        let body = serde_json::json!({
            "model": self.model,
            "stream": true,
            "messages": messages.iter().map(|m| serde_json::json!({
                "role": "user",
                "content": m.user_message,
            })).collect::<Vec<_>>(),
        });

        let response = self
            .client
            .post("https://api.x.ai/v1/chat/completions")
            .bearer_auth(&self.api_key)
            .json(&body)
            .send()
            .await
            .map_err(|e| AppError::Internal(format!("xAI request failed: {}", e)))?;

        if !response.status().is_success() {
            let status = response.status();
            let text = response.text().await.unwrap_or_default();
            return Err(AppError::Internal(format!(
                "xAI API error: {} - {}",
                status, text
            )));
        }

        let (tx, rx) = tokio::sync::mpsc::channel::<Result<String, String>>(32);

        tokio::spawn(async move {
            let mut byte_stream = response.bytes_stream();

            while let Some(chunk) = byte_stream.next().await {
                let bytes = match chunk {
                    Ok(b) => b,
                    Err(e) => {
                        let _ = tx.send(Err(format!("Stream error: {}", e))).await;
                        return;
                    }
                };

                // Each SSE chunk may contain multiple lines
                for line in std::str::from_utf8(&bytes).unwrap_or("").lines() {
                    if let Some(data) = line.strip_prefix("data: ") {
                        if data == "[DONE]" {
                            return;
                        }
                        if let Ok(chunk) = serde_json::from_str::<StreamChunk>(data) {
                            if let Some(content) = chunk
                                .choices
                                .into_iter()
                                .next()
                                .and_then(|c| c.delta.content)
                            {
                                let _ = tx.send(Ok(content)).await;
                            }
                        }
                    }
                }
            }
        });

        Ok(Box::pin(ReceiverStream::new(rx)))
    }
}
