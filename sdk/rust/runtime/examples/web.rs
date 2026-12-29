//! Run with --features service and request /stock/keyboard.
use axum::{
    extract::{Path, State},
    http::StatusCode,
    routing::get,
    Extension, Router,
};
use hybrid_runtime::prelude::*;
use serde::Deserialize;
#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum Sku {
    Keyboard,
    Mouse,
}
enum Stock {
    Available,
    SoldOut,
}
type Inventory = Component<Sku, Stock>;
async fn stock(
    State(service): State<Inventory>,
    Extension(scope): Extension<Scope>,
    Path(sku): Path<Sku>,
) -> Result<&'static str, StatusCode> {
    match service.within(&scope, sku).await {
        Ok(Stock::Available) => Ok("Available"),
        Ok(Stock::SoldOut) => Ok("SoldOut"),
        Err(_) => Err(StatusCode::SERVICE_UNAVAILABLE),
    }
}
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let inventory = Component::pure(|sku| match sku {
        Sku::Keyboard => Stock::Available,
        Sku::Mouse => Stock::SoldOut,
    });
    let router = Router::new()
        .route("/stock/{sku}", get(stock))
        .with_state(inventory);
    let address = std::env::var("HYBRID_ADDR")
        .unwrap_or_else(|_| "127.0.0.1:8080".into())
        .parse()?;
    Service::new(8.try_into()?).listen(address, router).await?;
    Ok(())
}
