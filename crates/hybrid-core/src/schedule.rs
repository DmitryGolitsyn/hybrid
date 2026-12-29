//! Finite local scheduling. The host owns the callbacks and their application types.
//! No knowledge of SQL, users, LLM providers or graph serialization.
#![deny(missing_docs)]

/// Additional, run-wide bounds for cooperative local callbacks.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Bounds {
    /// Includes idle role turns and event handlers that abstain.
    pub turns: u32,
    /// Maximum recipients for a single publication.
    pub fanout: u32,
    /// Total number of individual event deliveries.
    pub deliveries: u32,
    /// Total number of local relevance checks.
    pub reviews: u32,
}

impl Default for Bounds {
    fn default() -> Self {
        Self {
            turns: 32,
            fanout: 4,
            deliveries: 16,
            reviews: 4,
        }
    }
}

/// A scheduling decision. Slots are local to the current stage.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Turn {
    /// Index in the ordered handler table.
    pub slot: u32,
    /// None for a board turn, zero for opening, otherwise 1-based observation number.
    pub publication: Option<u32>,
}

/// Bounds exhausted before entering a callback.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Exhausted {
    /// The next turn exceeds the shared limit.
    Turns,
    /// Too many subscribers for this publication.
    Fanout,
    /// No more logical deliveries.
    Deliveries,
    /// No more judge calls.
    Reviews,
}

/// Scheduling primitives. One member in a round implements a repeated strategy.
pub enum Stage {
    /// Visit each slot once, in order.
    Sequence(u32),
    /// Repeat fair rounds while at least one member offered work.
    Rounds(u32),
    /// Fan out one opening and each committed observation to separate subscriptions.
    Events {
        /// Subscribers to the opening event.
        opened: u32,
        /// Subscribers to observation events, following the opening subscribers.
        checked: u32,
    },
}

/// One cursor shared by successive stages. A new stage never resets a bound.
pub struct Schedule {
    left: Bounds,
    stage: Stage,
    slot: u32,
    publication: u64,
    active: bool,
}

impl Schedule {
    /// Create a schedule for one investigation.
    pub fn new(bounds: Bounds) -> Self {
        Self {
            left: bounds,
            stage: Stage::Sequence(0),
            slot: 0,
            publication: 0,
            active: false,
        }
    }

    /// Install a fresh group of participants. New subscriptions see the existing board.
    pub fn begin(&mut self, stage: Stage) {
        self.stage = stage;
        self.slot = 0;
        self.publication = 0;
        self.active = false;
    }

    /// Reserve one local review before invoking the judge.
    pub fn review(&mut self) -> Result<(), Exhausted> {
        self.left.reviews = self.left.reviews.checked_sub(1).ok_or(Exhausted::Reviews)?;
        Ok(())
    }

    /// Supply the preceding turn's activity and the committed board length.
    /// None means this stage is idle. Only the run's goal policy can declare success.
    pub fn poll(&mut self, offered: bool, observations: usize) -> Result<Option<Turn>, Exhausted> {
        let turn = match self.stage {
            Stage::Sequence(count) => {
                if self.slot >= count {
                    return Ok(None);
                }
                Turn {
                    slot: self.slot,
                    publication: None,
                }
            }
            Stage::Rounds(count) => {
                self.active |= offered;
                if self.slot >= count {
                    if count == 0 || !self.active {
                        return Ok(None);
                    }
                    self.active = false;
                    self.slot = 0;
                }
                Turn {
                    slot: self.slot,
                    publication: None,
                }
            }
            Stage::Events { opened, checked } => {
                // Buffer only the cursor, never a fanout-sized queue. Observation order
                // is append-only. A rejected or repeated proposal appends nothing.
                loop {
                    if self.publication > observations as u64 {
                        return Ok(None);
                    }
                    let opening = self.publication == 0;
                    let count = if opening { opened } else { checked };
                    if count > self.left.fanout {
                        return Err(Exhausted::Fanout);
                    }
                    if self.slot < count {
                        let slot = if opening {
                            self.slot
                        } else {
                            opened.checked_add(self.slot).ok_or(Exhausted::Fanout)?
                        };
                        break Turn {
                            slot,
                            publication: Some(self.publication as u32),
                        };
                    }
                    if checked == 0 {
                        return Ok(None);
                    }
                    self.publication += 1;
                    self.slot = 0;
                }
            }
        };
        if self.left.turns == 0 {
            return Err(Exhausted::Turns);
        }
        if turn.publication.is_some() {
            self.left.deliveries = self
                .left
                .deliveries
                .checked_sub(1)
                .ok_or(Exhausted::Deliveries)?;
        }
        self.left.turns -= 1;
        self.slot += 1;
        Ok(Some(turn))
    }
}
