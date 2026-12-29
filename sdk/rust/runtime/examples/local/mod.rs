use hybrid_runtime::{chat::Configuration, Model};
pub fn model() -> Result<Model, Configuration> {
    let port = std::env::var("HYBRID_EXAMPLE_PORT")
        .unwrap_or_else(|_| "18768".into())
        .parse::<std::num::NonZeroU16>()
        .map_err(|_| Configuration::Endpoint)?;
    Model::new(
        &format!("http://127.0.0.1:{port}/v1/chat/completions"),
        "qwen2.5-0.5b-instruct",
    )
}
