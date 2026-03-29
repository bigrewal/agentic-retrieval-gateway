use crate::{Chunk, Chunker};
use uuid::Uuid;

pub struct RecursiveCharSplitter {
    chunk_size: usize,
    chunk_overlap: usize,
}


impl Chunker for RecursiveCharSplitter {
    fn chunk(&self, text: &str) -> Vec<Chunk> {
        let chunk_size = self.chunk_size;
        let chunk_overlap = self.chunk_overlap;
        
        let mut chunks = Vec::new();

        let mut chunk_start_idx = 0;

        while chunk_start_idx < text.len() {
            let chunk_end_idx = usize::min(chunk_start_idx + chunk_size, text.len());
            let chunk: &str = &text[chunk_start_idx..chunk_end_idx];

            chunks.push(
                Chunk {
                    document_id: Uuid::new_v4(),
                    text: chunk.to_string(),
                    chunk_index: chunks.len(),
                    char_offset: chunk_start_idx,
                }
            );

            if chunk_end_idx == text.len() {
                break;
            }

            chunk_start_idx += chunk_size - chunk_overlap;
        }

        chunks
    }
}

impl RecursiveCharSplitter {
    pub fn new(chunk_size: usize, chunk_overlap: usize) -> Self {
        RecursiveCharSplitter {
            chunk_size,
            chunk_overlap,
        }
    }
}