pub const SPAN_WINDOW: usize = 5;

pub const SEQ_SPACE: u32 = 1 << 31;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Span {
    pub first_seq: i32,
    pub last_seq: i32,
    pub base_offset: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Window {
    pub epoch: i16,
    pub spans: Vec<Span>,
}

impl Window {
    pub fn record(&mut self, epoch: i16, span: Span) {
        if epoch != self.epoch {
            self.epoch = epoch;
            self.spans.clear();
        }

        self.spans.push(span);
        if self.spans.len() > SPAN_WINDOW {
            self.spans.remove(0);
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NumericDecision {
    Accepted,
    Duplicate { base_offset: u64 },
    OutOfOrder { expected: i32, received: i32 },
    Fenced { current_epoch: i16 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProducerDecision {
    Accepted { epoch: u64, seq: u64 },
    Duplicate { last_seq: u64 },
    StaleEpoch { current_epoch: u64 },
    InvalidEpochSeq,
    SequenceGap { expected: u64, received: u64 },
}

pub fn validate_numeric(
    known: Option<&Window>,
    epoch: i16,
    first_seq: i32,
    last_seq: i32,
) -> NumericDecision {
    let Some(window) = known else {
        if first_seq != 0 {
            return NumericDecision::OutOfOrder {
                expected: 0,
                received: first_seq,
            };
        }
        return NumericDecision::Accepted;
    };
    if epoch < window.epoch {
        return NumericDecision::Fenced {
            current_epoch: window.epoch,
        };
    }
    if epoch > window.epoch {
        if first_seq != 0 {
            return NumericDecision::OutOfOrder {
                expected: 0,
                received: first_seq,
            };
        }
        return NumericDecision::Accepted;
    }

    if let Some(span) = window
        .spans
        .iter()
        .find(|span| span.first_seq == first_seq && span.last_seq == last_seq)
    {
        return NumericDecision::Duplicate {
            base_offset: span.base_offset,
        };
    }

    let expected = window
        .spans
        .last()
        .map_or(0, |span| next_seq(span.last_seq, 1));
    if first_seq == expected {
        return NumericDecision::Accepted;
    }
    NumericDecision::OutOfOrder {
        expected,
        received: first_seq,
    }
}

pub fn decide(
    current_epoch: Option<u64>,
    last_seq: Option<u64>,
    epoch: u64,
    seq: u64,
) -> ProducerDecision {
    let Some(current_epoch) = current_epoch else {
        return new_epoch(epoch, seq);
    };
    if epoch < current_epoch {
        return ProducerDecision::StaleEpoch { current_epoch };
    }
    if epoch > current_epoch {
        return new_epoch(epoch, seq);
    }

    let expected = match last_seq {
        Some(last_seq) if seq <= last_seq => return ProducerDecision::Duplicate { last_seq },
        Some(last_seq) => last_seq + 1,
        None => 0,
    };
    if seq == expected {
        return ProducerDecision::Accepted { epoch, seq };
    }
    ProducerDecision::SequenceGap {
        expected,
        received: seq,
    }
}

fn new_epoch(epoch: u64, seq: u64) -> ProducerDecision {
    if seq != 0 {
        return ProducerDecision::InvalidEpochSeq;
    }
    ProducerDecision::Accepted { epoch, seq }
}

pub fn next_seq(seq: i32, increment: u32) -> i32 {
    let wrapped = (i64::from(seq) + i64::from(increment)).rem_euclid(i64::from(SEQ_SPACE));
    i32::try_from(wrapped).unwrap_or(i32::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn window(epoch: i16, spans: &[(i32, i32, u64)]) -> Window {
        let mut window = Window::default();
        for &(first_seq, last_seq, base_offset) in spans {
            window.record(
                epoch,
                Span {
                    first_seq,
                    last_seq,
                    base_offset,
                },
            );
        }
        window
    }

    #[test]
    fn numeric_decision_table() {
        assert_eq!(validate_numeric(None, 0, 0, 2), NumericDecision::Accepted);
        assert_eq!(
            validate_numeric(None, 0, 3, 5),
            NumericDecision::OutOfOrder {
                expected: 0,
                received: 3
            }
        );

        let state = window(2, &[(0, 4, 10), (5, 9, 15)]);
        let known = Some(&state);
        assert_eq!(
            validate_numeric(known, 1, 0, 0),
            NumericDecision::Fenced { current_epoch: 2 }
        );
        assert_eq!(validate_numeric(known, 3, 0, 0), NumericDecision::Accepted);
        assert_eq!(
            validate_numeric(known, 3, 1, 1),
            NumericDecision::OutOfOrder {
                expected: 0,
                received: 1
            }
        );
        assert_eq!(
            validate_numeric(known, 2, 0, 4),
            NumericDecision::Duplicate { base_offset: 10 }
        );
        assert_eq!(
            validate_numeric(known, 2, 5, 9),
            NumericDecision::Duplicate { base_offset: 15 }
        );
        assert_eq!(
            validate_numeric(known, 2, 10, 12),
            NumericDecision::Accepted
        );
        assert_eq!(
            validate_numeric(known, 2, 12, 14),
            NumericDecision::OutOfOrder {
                expected: 10,
                received: 12
            }
        );
    }

    #[test]
    fn a_sequence_at_i32_max_continues_at_zero() {
        let state = window(0, &[(i32::MAX - 1, i32::MAX, 0)]);

        assert_eq!(
            validate_numeric(Some(&state), 0, 0, 3),
            NumericDecision::Accepted
        );
        assert_eq!(
            validate_numeric(Some(&state), 0, i32::MIN, 3),
            NumericDecision::OutOfOrder {
                expected: 0,
                received: i32::MIN
            }
        );
    }

    #[test]
    fn span_window_and_epoch_reset() {
        let spans: Vec<(i32, i32, u64)> = (0..7u8)
            .map(|i| (i32::from(i), i32::from(i), u64::from(i)))
            .collect();
        let mut state = window(1, &spans);
        assert_eq!(state.spans.len(), SPAN_WINDOW);
        assert_eq!(state.spans.first().unwrap().first_seq, 2);

        state.record(
            2,
            Span {
                first_seq: 0,
                last_seq: 3,
                base_offset: 100,
            },
        );
        assert_eq!(state.epoch, 2);
        assert_eq!(state.spans.len(), 1);
    }

    #[test]
    fn http_decision_table() {
        assert_eq!(
            decide(None, None, 3, 0),
            ProducerDecision::Accepted { epoch: 3, seq: 0 }
        );
        assert_eq!(decide(None, None, 3, 1), ProducerDecision::InvalidEpochSeq);
        assert_eq!(
            decide(Some(3), Some(5), 2, 0),
            ProducerDecision::StaleEpoch { current_epoch: 3 }
        );
        assert_eq!(
            decide(Some(3), Some(5), 4, 0),
            ProducerDecision::Accepted { epoch: 4, seq: 0 }
        );
        assert_eq!(
            decide(Some(3), Some(5), 3, 5),
            ProducerDecision::Duplicate { last_seq: 5 }
        );
        assert_eq!(
            decide(Some(3), Some(5), 3, 6),
            ProducerDecision::Accepted { epoch: 3, seq: 6 }
        );
        assert_eq!(
            decide(Some(3), Some(u64::MAX), 3, u64::MAX),
            ProducerDecision::Duplicate { last_seq: u64::MAX }
        );
        assert_eq!(
            decide(Some(3), None, 3, 2),
            ProducerDecision::SequenceGap {
                expected: 0,
                received: 2
            }
        );
    }

    #[test]
    fn seq_wraps_at_i32_max() {
        assert_eq!(next_seq(0, 5), 5);
        assert_eq!(next_seq(i32::MAX, 1), 0);
        assert_eq!(next_seq(i32::MAX - 1, 3), 1);
    }
}
