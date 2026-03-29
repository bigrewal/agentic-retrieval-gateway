use tonic_prost_build::configure;

fn main() -> Result<(), Box<dyn std::error::Error>>{
    configure()
    .compile_protos(
        &[
            "proto/health.proto",
            "proto/ingest.proto",
            "proto/retrieval.proto",
            "proto/chat.proto",
        ],
        &["proto/"],
    )?;

    Ok(())
}