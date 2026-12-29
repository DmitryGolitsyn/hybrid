//! An existing Axum application owns the listener, shutdown signal and model.
//! Run with --features agent,http and set MODEL_URL to a chat completions URL.
use axum::{
    extract::State, http::StatusCode, response::IntoResponse, routing::post, Extension, Json,
    Router,
};
use hybrid_runtime::prelude::*;
use serde::Deserialize;
use tokio::net::TcpListener;

#[derive(Deserialize)]
struct Question {
    question: String,
}

async fn answer(
    State(model): State<Model>,
    Extension(scope): Extension<Scope>,
    Json(input): Json<Question>,
) -> Result<impl IntoResponse, StatusCode> {
    let output =
        model
            .stream_within(&scope, input.question)
            .await
            .map_err(|error| match error {
                Error::Limit(_) => StatusCode::PAYLOAD_TOO_LARGE,
                _ => StatusCode::SERVICE_UNAVAILABLE,
            })?;
    Ok(output.into_sse())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let model = Model::new(&std::env::var("MODEL_URL")?, std::env::var("MODEL_NAME")?)?;
    let policy = Service::new(8.try_into()?);
    let router = Router::new()
        .route("/answer", post(answer))
        .with_state(model)
        .layer(policy.layer())
        .merge(policy.probes());
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    println!("{}", listener.local_addr()?);
    axum::serve(listener, router)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}
