import { useState } from "react";

interface IngestResponse {
    job_id: string;
}

interface JobStatusResponse {
  status: string;
}

export default function UploadPanel() {
  // State variables — like Rust's let mut, but React re-renders when they change
  const [file, setFile] = useState<File | null>(null);
  const [jobId, setJobId] = useState("");
  const [status, setStatus] = useState("");
  const [uploading, setUploading] = useState(false);

  const handleFileChange = (e: React.ChangeEvent<HTMLInputElement>) => {
    setFile(e.target.files?.[0] ?? null);
  };

  const handleUpload = async () => {
    if (!file) return;
    setUploading(true);
    setStatus("");

    const formData = new FormData();
    formData.append("file", file);

    const res = await fetch("http://localhost:3000/api/ingest", {
      method: "POST",
      body: formData,
    });

    const data: IngestResponse = await res.json();
    setJobId(data.job_id);
    setUploading(false);

    pollStatus(data.job_id);
  };

  const pollStatus = (id: string) => {
    const interval = setInterval(async () => {
      const res = await fetch(`http://localhost:3000/api/jobs/${id}`);
      const data: JobStatusResponse = await res.json();
      setStatus(data.status);

      // Stop polling once the job is done
      if (data.status === "completed" || data.status === "failed") {
        clearInterval(interval);
      }
    }, 2000);
  };

  return (
    <div>
      <h2>Upload Document</h2>
      <input type="file" onChange={handleFileChange} />
      <button onClick={handleUpload} disabled={!file || uploading}>
        {uploading ? "Uploading..." : "Upload"}
      </button>
      {jobId && <p>Job ID: {jobId}</p>}
      {status && <p>Status: {status}</p>}
    </div>
  );
}