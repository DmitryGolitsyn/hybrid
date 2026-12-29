//! In-memory recovery example. For a restart with persisted state, see hybrid-postgres.
use hybrid::delivery::{resume, Claim, Event, Journal, Phase, Recipient, Reply};

#[derive(Copy, Clone, PartialEq, Eq)]
enum Preference {
    Go,
}
struct Recorded(Preference);
struct Log(Phase, Preference);
#[derive(Debug)]
struct InvalidTransition;

impl Log {
    fn record(&mut self, event: Event) -> Result<Phase, InvalidTransition> {
        self.0 = self.0.transition(event).ok_or(InvalidTransition)?.phase;
        Ok(self.0)
    }
}

impl Journal for Log {
    type Command = Preference;
    type Receipt = Recorded;
    type Error = InvalidTransition;
    fn load(&mut self) -> Result<Phase, Self::Error> {
        Ok(self.0)
    }
    fn command(&self) -> &Preference {
        &self.1
    }
    fn claim(&mut self) -> Result<Claim, Self::Error> {
        self.record(Event::Claim)?;
        Ok(Claim::Acquired)
    }
    fn lost(&mut self) -> Result<Phase, Self::Error> {
        self.record(Event::Lost)
    }
    fn resolve(&mut self, receipt: Option<Recorded>) -> Result<Phase, Self::Error> {
        match receipt {
            Some(Recorded(value)) if value == self.1 => self.record(Event::Applied),
            Some(_) => Err(InvalidTransition),
            None if self.0 == Phase::Review => Ok(self.0),
            None => self.record(Event::Missing),
        }
    }
}

#[derive(Default)]
struct Memory(Option<Preference>);
impl Recipient<Preference, Recorded, InvalidTransition> for Memory {
    fn send(&mut self, value: &Preference) -> Result<Reply<Recorded>, InvalidTransition> {
        assert!(self.0.is_none(), "unexpected second dispatch");
        self.0 = Some(*value);
        Ok(Reply::Lost)
    }
    fn lookup(&mut self, _: &Preference) -> Result<Option<Recorded>, InvalidTransition> {
        Ok(self.0.map(Recorded))
    }
}

fn main() -> Result<(), InvalidTransition> {
    let mut log = Log(Phase::Proposed, Preference::Go);
    let mut memory = Memory::default();
    log.record(Event::Approve)?;
    assert_eq!(resume(&mut log, &mut memory)?, Phase::Unknown);
    assert_eq!(resume(&mut log, &mut memory)?, Phase::Applied);
    assert_eq!(resume(&mut log, &mut memory)?, Phase::Applied);
    println!("Unknown -> Applied, one dispatch");
    Ok(())
}

#[test]
fn loss_after_write() {
    main().unwrap();
}

#[test]
fn late_receipt_after_restart() {
    let mut log = Log(Phase::Sending, Preference::Go);
    let mut memory = Memory::default();
    for _ in 0..2 {
        assert_eq!(resume(&mut log, &mut memory).unwrap(), Phase::Review);
    }
    memory.0 = Some(Preference::Go);
    assert_eq!(resume(&mut log, &mut memory).unwrap(), Phase::Applied);
}
