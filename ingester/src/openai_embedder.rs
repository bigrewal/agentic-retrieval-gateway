use common::embeddings::EmbeddingProvider;
use common::error::AppError;

use reqwest::Client;

pub struct OpenAIEmbedder {
    client: Client,
    api_key: String,
    model: String,
    base_url: String,
}

#[derive(serde::Deserialize)]
struct EmbeddingResponse {
    data: Vec<EmbeddingData>,
}

#[derive(serde::Deserialize)]
struct EmbeddingData {
    embedding: Vec<f32>,
}

impl OpenAIEmbedder {
    pub fn new(api_key: String, model: String, base_url: String) -> Self {
        Self {
            client: Client::new(),
            api_key,
            model,
            base_url,
        }
    }

    pub fn new_ollama(model: String, host: String) -> Self {
        Self {
            client: Client::new(),
            api_key: String::new(),
            model,
            base_url: format!("{}/v1/embeddings", host.trim_end_matches('/')),
        }
    }
}

#[async_trait::async_trait]
impl EmbeddingProvider for OpenAIEmbedder {
    async fn embed_batch(&self, texts: &[&str]) -> Result<Vec<Vec<f32>>, AppError> {
        let output = self
            .client
            .post(&self.base_url)
            .bearer_auth(&self.api_key)
            .json(&serde_json::json!({
                "input": texts,
                "model": self.model,
            }))
            .send()
            .await;

        let response = match output {
            Ok(resp) => resp,
            Err(e) => return Err(AppError::Internal(format!("Request failed: {}", e))),
        };

        if !response.status().is_success() {
            let status = response.status();
            let text = response.text().await.unwrap_or_default();
            return Err(AppError::Internal(format!(
                "API error: {} - {}",
                status, text
            )));
        }

        let json = response
            .json::<EmbeddingResponse>()
            .await
            .map_err(|e| AppError::Internal(format!("Failed to parse response: {}", e)))?;

        let embeddings = json.data.into_iter().map(|d| d.embedding).collect();
        Ok(embeddings)
    }

    fn dimension(&self) -> usize {
        768
    }
}
