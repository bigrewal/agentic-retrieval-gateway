# Agentic Retrieval Gateway

A learning project for Rust + gRPC. Implements a RAG (Retrieval-Augmented Generation) pipeline exposing both a gRPC API and a REST API.

## What it does

- **Ingest** documents asynchronously — split into chunks, embedded via ollama, stored in PostgreSQL with pgvector
- **Retrieve** semantically similar chunks using cosine similarity
- **Chat** — stream LLM responses via xAI Grok

## Stack

- **Rust** — async with tokio, multi-crate workspace
- **gRPC** — tonic + protobuf
- **REST** — axum
- **Vector search** — PostgreSQL + pgvector
- **Embeddings** — ollama (`nomic-embed-text`)
- **LLM** — xAI Grok (streaming)
- **Observability** — OpenTelemetry → Jaeger

## Run locally

```bash
cp .env.example .env
# fill in LLM_API_KEY and AI_MODEL in .env

docker compose up
```

That's it. Starts postgres, jaeger, ollama (pulls the embedding model), and the gateway.

- gRPC: `localhost:50051`
- REST: `localhost:3000`
- Jaeger UI: `localhost:16686`

## Test with curl

```bash
# Ingest a document
curl -X POST http://localhost:3000/api/ingest -F "file=@/path/to/file.txt"

# Check job status
curl http://localhost:3000/api/jobs/<job_id>

# Retrieve similar chunks
curl -X POST http://localhost:3000/api/retrieve \
  -H "Content-Type: application/json" \
  -d '{"query": "your question here", "top_k": 5}'

# Stream chat (SSE)
curl -N -X POST http://localhost:3000/api/chat \
  -H "Content-Type: application/json" \
  -d '{"conversation_id": "session-1", "message": "your question"}'
```

## Test with grpcurl

```bash
grpcurl -plaintext \
  -proto protos/proto/retrieval.proto \
  -H 'authorization: Bearer test' \
  -d '{"query": "your question", "top_k": 5, "filters": {}}' \
  localhost:50051 agentic_retrieval.RetrievalService/Retrieve
```

## Load test

```bash
ghz --insecure \
  --proto protos/proto/retrieval.proto \
  --import-paths protos/proto \
  --call agentic_retrieval.RetrievalService.Retrieve \
  --data-file load_test/retrieve_payload.json \
  --metadata '{"authorization": "Bearer test"}' \
  --concurrency 10 --total 200 \
  localhost:50051
```
