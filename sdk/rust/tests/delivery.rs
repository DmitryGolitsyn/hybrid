use hybrid::delivery::{Event, Outbox, Phase};
#[test]
fn shared_transition_matrix() {
    use Phase::*;
    let rows: Vec<_> = include_str!("data/delivery.tsv").lines().skip(1).collect();
    let phases = [
        Proposed, Ready, Sending, Unknown, Review, Applied, Conflict, Denied, Cancelled,
    ];
    assert_eq!(phases.len(), rows.len());
    for (phase, row) in phases.into_iter().zip(rows) {
        let fields: Vec<_> = row.split_whitespace().collect();
        assert_eq!(fields.len(), 11);
        assert_eq!(format!("{phase:?}"), fields[0]);
        assert_eq!(format!("{:?}", phase.next_step()), fields[1]);
        for (signal, expected) in [
            Event::Approve,
            Event::Claim,
            Event::Block,
            Event::Lost,
            Event::Missing,
            Event::Applied,
            Event::Conflict,
            Event::Denied,
            Event::Cancel,
        ]
        .into_iter()
        .zip(&fields[2..])
        {
            let actual = phase.transition(signal);
            assert_eq!(
                actual.map_or("-".to_owned(), |change| format!("{:?}", change.phase)),
                *expected
            );
            if let Some(change) = actual {
                let queue = if *expected == "Ready" {
                    Outbox::Enqueue
                } else if phase == Ready {
                    Outbox::Remove
                } else {
                    Outbox::Keep
                };
                assert_eq!(change.outbox, queue);
            }
        }
    }
}
