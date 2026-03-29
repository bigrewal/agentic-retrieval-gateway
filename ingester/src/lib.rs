pub mod recursive_char_splitter;
pub mod openai_embedder;

pub use recursive_char_splitter::RecursiveCharSplitter;

use uuid::Uuid;
use std::io::Result;

pub struct Chunk {
    pub document_id: Uuid,
    pub text: String, 
    pub chunk_index: usize,
    pub char_offset: usize,
}

pub trait Chunker {
    fn chunk(&self, text: &str) -> Vec<Chunk>;
}

pub async fn save_document(storage_dir: &str, document_id: Uuid, filename: &str, content: &[u8]) -> Result<()> {
    let dir_path = format!("{}/{}/", storage_dir, document_id);
    let file_path = format!("{}{}", dir_path, filename);

    // Create the directory if it doesn't exist
    tokio::fs::create_dir_all(&dir_path).await?;

    // Write the content to the file
    tokio::fs::write(&file_path, content).await?;

    Ok(())
}