import { useState } from "react";

interface Chunk {
  chunk_id: number;
  text: string;
  score: number;
  source: string;
}

export default function SearchPanel() {
  const [query, setQuery] = useState("");
  const [topK, setTopK] = useState(5);
  const [chunks, setChunks] = useState<Chunk[]>([]);
  const [loading, setLoading] = useState(false);

  const handleSearch = async () => {
    setLoading(true);
    const res = await fetch("http://localhost:3000/api/retrieve", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ query, top_k: topK }),
    });
    const data: Chunk[] = await res.json();
    setChunks(data);
    setLoading(false);
  };

  return (
    <div>
      <h2>Search</h2>
      <input
        type="text"
        placeholder="Enter search query"
        value={query}
        onChange={(e) => setQuery(e.target.value)}
      />
      <label>
        Top K:{" "}
        <input
          type="range"
          min={1}
          max={20}
          value={topK}
          onChange={(e) => setTopK(Number(e.target.value))}
        />
        {topK}
      </label>
      <button onClick={handleSearch} disabled={!query || loading}>
        {loading ? "Searching..." : "Search"}
      </button>

      {chunks.map((chunk) => (
        <div key={chunk.chunk_id} style={{ border: "1px solid #ccc", margin: "8px 0", padding: "8px" }}>
          <strong>Score: {chunk.score.toFixed(4)}</strong> — {chunk.source}
          <p>{chunk.text}</p>
        </div>
      ))}
    </div>
  );
}
