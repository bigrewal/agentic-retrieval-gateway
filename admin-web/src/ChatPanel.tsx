import { useState } from "react";

export default function ChatPanel() {
  const [message, setMessage] = useState("");
  const [conversationId] = useState("default");
  const [response, setResponse] = useState("");
  const [streaming, setStreaming] = useState(false);

  const handleSend = async () => {
    setStreaming(true);
    setResponse("");

    const res = await fetch("http://localhost:3000/api/chat", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ conversation_id: conversationId, message }),
    });

    // res.body is a ReadableStream — we read SSE events from it
    const reader = res.body?.getReader();
    const decoder = new TextDecoder();

    if (!reader) return;

    while (true) {
      const { done, value } = await reader.read();
      if (done) break;

      // Decode the bytes into text
      const text = decoder.decode(value, { stream: true });

      // SSE format: each event is "data: <content>\n\n"
      // There may be multiple events in one chunk
      const lines = text.split("\n");
      for (const line of lines) {
        if (line.startsWith("data: ")) {
          const token = line.slice(6); // remove "data: " prefix
          setResponse((prev) => prev + token);
        }
      }
    }

    setStreaming(false);
  };

  return (
    <div>
      <h2>Chat</h2>
      <input
        type="text"
        placeholder="Type a message"
        value={message}
        onChange={(e) => setMessage(e.target.value)}
        onKeyDown={(e) => e.key === "Enter" && !streaming && handleSend()}
      />
      <button onClick={handleSend} disabled={!message || streaming}>
        {streaming ? "Streaming..." : "Send"}
      </button>
      {response && (
        <div style={{ whiteSpace: "pre-wrap", marginTop: "8px", padding: "8px", background: "#f5f5f5" }}>
          {response}
        </div>
      )}
    </div>
  );
}
