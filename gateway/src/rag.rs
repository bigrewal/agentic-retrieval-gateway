use protos::agentic_retrieval::{ChatMessage, Chunk};

pub fn build_rag_messages(
    conversation_id: String,
    user_message: String,
    chunks: &[Chunk],
) -> Vec<ChatMessage> {
    let mut prompt = String::from(
        "Answer the user's question using the retrieved context below. \
         If the context is insufficient, say what is missing and answer only from the available context.\n\n",
    );

    prompt.push_str("Retrieved context:\n");
    for (index, chunk) in chunks.iter().enumerate() {
        prompt.push_str(&format!(
            "[{}] source={} score={:.4}\n{}\n\n",
            index + 1,
            chunk.source,
            chunk.score,
            chunk.text
        ));
    }

    prompt.push_str("User question:\n");
    prompt.push_str(&user_message);

    vec![ChatMessage {
        conversation_id,
        user_message: prompt,
    }]
}
