//! Fallible I/O and a pure rule. A domain error remains available as the source.
use hybrid_runtime::prelude::*;
use std::io;

struct Report(Vec<u8>);
struct Text(String);
#[derive(Debug, PartialEq)]
struct LineCount(usize);
async fn read_report(report: Report) -> io::Result<Text> {
    use tokio::io::AsyncReadExt;
    let mut buffer = String::new();
    report.0.as_slice().read_to_string(&mut buffer).await?;
    Ok(Text(buffer))
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Error> {
    let pipeline = Component::new(read_report).then(Component::pure(|text: Text| {
        LineCount(text.0.lines().count())
    }));
    assert_eq!(
        pipeline.run(Report(b"first\nsecond".to_vec())).await?,
        LineCount(2)
    );
    let failure = pipeline.run(Report(vec![255])).await.unwrap_err();
    assert!(matches!(failure,Error::Handler(e) if e.is::<io::Error>()));
    Ok(())
}
