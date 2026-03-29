-- Add migration script here
-- documents table: id UUID PRIMARY KEY, filename TEXT NOT NULL, content_type TEXT, status TEXT NOT NULL DEFAULT 'pending', raw_path TEXT, created_at TIMESTAMPTZ NOT NULL DEFAULT now()

CREATE TABLE IF NOT EXISTS documents (
    id UUID PRIMARY KEY,
    filename TEXT NOT NULL,
    content_type TEXT,
    status TEXT NOT NULL DEFAULT 'pending',
    raw_path TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);