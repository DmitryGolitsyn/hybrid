# hybrid-recording

**Experimental alpha · Rust 1.85+ · Apache-2.0.** APIs may change before the next release.

Record and replay a bounded choices protocol for interoperability tests. Keep program identifiers stable across replay. The adapter uses blocking file I/O. Run it in offline tools or off the async executor. Saving creates a new file and refuses to replace an existing one.

```rust
use hybrid_recording::Symbol;

fn main() -> std::io::Result<()> {
    assert_eq!(Symbol::new("Approved_1")?.name(), "Approved_1");
    assert!(Symbol::new("invalid label").is_err());
    Ok(())
}
```

From the repository root, choose a new output directory and compare the two results.

```sh
dir=$(mktemp -d)
cargo run --locked -p hybrid-recording --example transfer -- sql record "$dir/trace.json"
cargo run --locked -p hybrid-recording --example transfer -- sql replay "$dir/trace.json"
```
