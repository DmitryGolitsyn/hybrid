mod local;
use schemars::JsonSchema;
use serde::Deserialize;

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct Invoice {
    number: u32,
    total_cents: u32,
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let model = local::model()?;
    let invoice = model
        .extract::<Invoice>("Invoice number 42. The total is 650 cents.")
        .await?;
    println!(
        "Invoice {} for {} cents",
        invoice.number, invoice.total_cents
    );
    if invoice.number != 42 || invoice.total_cents != 650 {
        return Err("unexpected invoice".into());
    }
    Ok(())
}
