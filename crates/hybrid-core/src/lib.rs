//! Deterministic rules. No I/O, clock, SDK types or application policy.
#![doc = include_str!("../README.md")]
#![forbid(unsafe_code)]
#![deny(missing_docs)]

#[derive(Debug, PartialEq, Eq)]
/// The requested charge exceeded the available units.
pub struct Exhausted;

/// Return the balance after one charge, or Exhausted on underflow.
pub fn spend(available: u32, requested: u32) -> Result<u32, Exhausted> {
    available.checked_sub(requested).ok_or(Exhausted)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splitting_a_charge_preserves_the_outcome() {
        for available in 0..=16 {
            for first in 0..=16 {
                for second in 0..=16 {
                    let split = spend(available, first).and_then(|left| spend(left, second));
                    assert_eq!(split, spend(available, first + second));
                }
            }
        }
    }
}

pub mod delivery;
pub mod meter;
pub mod protocol;
pub mod run;
pub mod schedule;
