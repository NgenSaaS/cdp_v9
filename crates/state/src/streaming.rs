use serde::{Deserialize, Serialize};
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Event<T> {
    pub offset: u64,
    pub event_time: u64,
    pub payload: T,
}
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Watermark {
    pub value: u64,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum LateEventPolicy {
    Drop,
    Process,
    Quarantine,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum EventDisposition {
    OnTime,
    DroppedLate,
    ProcessedLate,
    QuarantinedLate,
}
impl Watermark {
    pub fn advance(&mut self, value: u64) {
        self.value = self.value.max(value)
    }
    #[must_use]
    pub fn accepts(&self, event_time: u64) -> bool {
        event_time >= self.value
    }
    #[must_use]
    pub fn classify(&self, event_time: u64, policy: LateEventPolicy) -> EventDisposition {
        if self.accepts(event_time) {
            EventDisposition::OnTime
        } else {
            match policy {
                LateEventPolicy::Drop => EventDisposition::DroppedLate,
                LateEventPolicy::Process => EventDisposition::ProcessedLate,
                LateEventPolicy::Quarantine => EventDisposition::QuarantinedLate,
            }
        }
    }
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Backpressure {
    pub capacity: usize,
    pub in_flight: usize,
}
impl Backpressure {
    pub fn validate(&self) -> Result<(), String> {
        if self.capacity == 0 {
            return Err("backpressure capacity must be greater than zero".into());
        }
        if self.in_flight > self.capacity {
            return Err("in-flight count exceeds capacity".into());
        }
        Ok(())
    }
    pub fn acquire(&mut self) -> bool {
        if self.in_flight >= self.capacity {
            false
        } else {
            self.in_flight += 1;
            true
        }
    }
    pub fn acknowledge(&mut self) {
        self.in_flight = self.in_flight.saturating_sub(1)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn enforces_capacity() {
        let mut b = Backpressure {
            capacity: 1,
            in_flight: 0,
        };
        assert!(b.acquire());
        assert!(!b.acquire());
        b.acknowledge();
        assert!(b.acquire())
    }
    #[test]
    fn classifies_late_events_and_rejects_invalid_bounds() {
        let watermark = Watermark { value: 10 };
        assert_eq!(
            watermark.classify(9, LateEventPolicy::Quarantine),
            EventDisposition::QuarantinedLate
        );
        assert_eq!(
            watermark.classify(10, LateEventPolicy::Drop),
            EventDisposition::OnTime
        );
        assert!(
            Backpressure {
                capacity: 0,
                in_flight: 0
            }
            .validate()
            .is_err()
        );
        assert!(
            Backpressure {
                capacity: 1,
                in_flight: 2
            }
            .validate()
            .is_err()
        );
    }
}
