# hybrid-core

**Experimental alpha · Rust 1.85+ · Apache-2.0.** APIs may change before the next release.

Deterministic protocol implementation for the Hybrid SDKs. Applications usually start with hybrid. This crate owns state transitions, scheduling and accounting. The host supplies time, I/O, authorization and acceptance rules.

```rust
use hybrid_core::{spend, Exhausted};
assert_eq!(spend(4, 3), Ok(1));
assert_eq!(spend(1, 2), Err(Exhausted));
```
