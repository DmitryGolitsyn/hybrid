//! Two independent opinions. The judge resolves disagreement explicitly.
use hybrid_runtime::prelude::*;
use std::convert::Infallible;
#[derive(Clone)]
struct Release {
    tests_passed: bool,
    canary_healthy: bool,
}
#[derive(Debug, PartialEq)]
enum Verdict {
    Ship,
    Hold,
}
fn assess(ok: bool) -> Verdict {
    if ok {
        Verdict::Ship
    } else {
        Verdict::Hold
    }
}
async fn unanimous(_: Release, votes: Vec<Verdict>) -> Result<Verdict, Infallible> {
    Ok(assess(votes.iter().all(|v| *v == Verdict::Ship)))
}
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Error> {
    let tests = Component::pure(|r: Release| assess(r.tests_passed));
    let canary = Component::pure(|r: Release| assess(r.canary_healthy));
    let team = Team::new().member(tests).member(canary).judge(unanimous);
    let verdict = team
        .run(Release {
            tests_passed: true,
            canary_healthy: false,
        })
        .await?;
    assert_eq!(verdict, Verdict::Hold);
    println!("{verdict:?}");
    Ok(())
}
