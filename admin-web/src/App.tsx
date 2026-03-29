import UploadPanel from "./UploadPanel";
import SearchPanel from "./SearchPanel";
import ChatPanel from "./ChatPanel";

export default function App() {
  return (
    <div style={{ maxWidth: "800px", margin: "0 auto", padding: "20px" }}>
      <h1>Agentic Retrieval Gateway</h1>
      <UploadPanel />
      <hr />
      <SearchPanel />
      <hr />
      <ChatPanel />
    </div>
  );
}
