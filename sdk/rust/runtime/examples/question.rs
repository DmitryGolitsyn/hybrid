mod local;
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let model = local::model()?;
    let text = model
        .ask("What does SQL stand for? Answer in one sentence.")
        .await?;
    println!("{text}");
    Ok(())
}
