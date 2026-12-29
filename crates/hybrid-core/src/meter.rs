//! Conservative, integer accounting for one model attempt.
#![deny(missing_docs)]

/// A nonnegative amount in millionths of a US dollar.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct MicroUsd(pub u64);

/// Token counts for a ceiling or a measured response.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Tokens {
    /// Input tokens, including the rendered chat template.
    pub input: u32,
    /// Generated tokens including any hidden billable tokens.
    pub output: u32,
}

/// Price for a thousand tokens of each kind.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Tariff {
    /// Price of 1,000 input tokens.
    pub input: MicroUsd,
    /// Price of 1,000 generated tokens.
    pub output: MicroUsd,
}

impl Tariff {
    /// Round the sum up once per call. None means unrepresentable cost.
    pub fn quote(self, tokens: Tokens) -> Option<MicroUsd> {
        let total = u128::from(tokens.input) * u128::from(self.input.0)
            + u128::from(tokens.output) * u128::from(self.output.0);
        u64::try_from(total.div_ceil(1000)).ok().map(MicroUsd)
    }
}

/// A single-flight reservation. Unknown usage keeps the full amount unavailable.
#[derive(Debug)]
pub struct Reservation {
    balance: MicroUsd,
    tariff: Tariff,
    limit: Tokens,
    maximum: MicroUsd,
}

impl Reservation {
    /// Reject before dispatch if even the worst allowed response cannot fit.
    pub fn new(balance: MicroUsd, tariff: Tariff, limit: Tokens) -> Option<Self> {
        let maximum = tariff.quote(limit)?;
        (maximum <= balance).then_some(Self {
            balance,
            tariff,
            limit,
            maximum,
        })
    }

    /// Settle once. Invalid metering cannot release the reservation.
    pub fn settle(self, usage: Option<Tokens>) -> Settlement {
        let charge = usage
            .filter(|t| t.input <= self.limit.input && t.output <= self.limit.output)
            .and_then(|t| self.tariff.quote(t));
        Settlement {
            remaining: MicroUsd(self.balance.0 - charge.unwrap_or(self.maximum).0),
            reserved: self.maximum,
            charge,
        }
    }
}

/// Result of pricing one completed or ambiguous attempt.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Settlement {
    /// Available for future calls.
    pub remaining: MicroUsd,
    /// Upper bound authorized at dispatch.
    pub reserved: MicroUsd,
    /// Price of measured usage, if trustworthy.
    pub charge: Option<MicroUsd>,
}

#[test]
fn rounded_once_and_never_wrapped() {
    let tariff = Tariff {
        input: MicroUsd(1),
        output: MicroUsd(2),
    };
    let cap = Tokens {
        input: 1000,
        output: 500,
    };
    assert!(Reservation::new(MicroUsd(1), tariff, cap).is_none());
    let reserve = || Reservation::new(MicroUsd(2), tariff, cap).unwrap();
    let result = reserve().settle(Some(Tokens {
        input: 1,
        output: 1,
    }));
    assert_eq!(result.charge, Some(MicroUsd(1)));
    assert_eq!(result.remaining, MicroUsd(1));
    assert_eq!(reserve().settle(None).remaining, MicroUsd(0));
    assert_eq!(
        reserve()
            .settle(Some(Tokens {
                input: 1001,
                output: 0
            }))
            .charge,
        None
    );
    let extreme = Tariff {
        input: MicroUsd(u64::MAX),
        output: MicroUsd(u64::MAX),
    };
    assert_eq!(extreme.quote(cap), None);
}
