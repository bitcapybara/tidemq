use std::{
    collections::{BTreeMap, HashMap},
    ops::Bound::{Excluded, Unbounded},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

use anyhow::{Context, Result, ensure};
use serde::Serialize;
use tidemq_protocol::Id;
use tidemq_sdk::Message;

const TAG: &[u8] = b"TDMQPER1";
const ENTRY_BUDGET_BYTES: usize = 384;
pub(crate) const RETIRED_INTERVAL_BUDGET_BYTES: usize = 64;

#[derive(Default, Serialize)]
pub struct Entry {
    pub sequence: usize,
    pub started_ns: Option<u64>,
    pub committed_ns: Option<u64>,
    pub received_ns: Option<u64>,
    pub acknowledged_ns: Option<u64>,
    pub committed_id: Option<String>,
    pub received_id: Option<String>,
}

#[derive(Default)]
struct Lane {
    entries: HashMap<usize, Entry>,
    retirement: Retirement,
}

#[derive(Default)]
pub struct Retirement {
    retired_through: Option<u64>,
    intervals: BTreeMap<u64, u64>,
    charged_bytes: usize,
}

impl Retirement {
    pub fn contains(&self, ordinal: u64) -> bool {
        self.retired_through
            .is_some_and(|watermark| ordinal <= watermark)
            || self
                .intervals
                .range(..=ordinal)
                .next_back()
                .is_some_and(|(_, end)| *end >= ordinal)
    }

    pub fn retire(&mut self, ordinal: u64, budget: &Budget) -> Result<()> {
        ensure!(!self.contains(ordinal), "Duplicate completed sequence");
        let previous = self
            .intervals
            .range(..ordinal)
            .next_back()
            .map(|(start, end)| (*start, *end));
        let following = self
            .intervals
            .range((Excluded(ordinal), Unbounded))
            .next()
            .map(|(start, end)| (*start, *end));
        let merge_previous = previous
            .and_then(|(_, end)| end.checked_add(1))
            .is_some_and(|next| next == ordinal);
        let merge_following = ordinal
            .checked_add(1)
            .zip(following.map(|(start, _)| start))
            .is_some_and(|(next, start)| next == start);
        let start = if merge_previous {
            previous.context("Missing previous retirement interval")?.0
        } else {
            ordinal
        };
        let end = if merge_following {
            following
                .context("Missing following retirement interval")?
                .1
        } else {
            ordinal
        };
        if merge_previous {
            self.intervals
                .remove(&previous.context("Missing previous retirement interval")?.0);
        }
        if merge_following {
            self.intervals.remove(
                &following
                    .context("Missing following retirement interval")?
                    .0,
            );
        }
        if !merge_previous && !merge_following {
            budget.reserve(RETIRED_INTERVAL_BUDGET_BYTES)?;
            self.charged_bytes = self
                .charged_bytes
                .checked_add(RETIRED_INTERVAL_BUDGET_BYTES)
                .context("Retirement interval budget overflow")?;
        } else if merge_previous && merge_following {
            budget.release(RETIRED_INTERVAL_BUDGET_BYTES)?;
            self.charged_bytes = self
                .charged_bytes
                .checked_sub(RETIRED_INTERVAL_BUDGET_BYTES)
                .context("Retirement interval accounting underflow")?;
        }
        self.intervals.insert(start, end);
        self.advance(budget)
    }

    fn advance(&mut self, budget: &Budget) -> Result<()> {
        while let Some((start, end)) = self
            .intervals
            .first_key_value()
            .map(|(start, end)| (*start, *end))
        {
            let expected = match self.retired_through {
                Some(watermark) => watermark.checked_add(1),
                None => Some(0),
            };
            if expected != Some(start) {
                break;
            }
            self.intervals.remove(&start);
            self.retired_through = Some(end);
            self.charged_bytes = self
                .charged_bytes
                .checked_sub(RETIRED_INTERVAL_BUDGET_BYTES)
                .context("Retirement interval accounting underflow")?;
            budget.release(RETIRED_INTERVAL_BUDGET_BYTES)?;
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn interval_count(&self) -> usize {
        self.intervals.len()
    }

    #[cfg(test)]
    pub(crate) fn retired_through(&self) -> Option<u64> {
        self.retired_through
    }

    #[cfg(test)]
    pub(crate) fn charged_bytes(&self) -> usize {
        self.charged_bytes
    }
}

pub struct Budget {
    limit: usize,
    used: AtomicUsize,
}

impl Budget {
    pub fn new(limit: usize) -> Self {
        Self {
            limit,
            used: AtomicUsize::new(0),
        }
    }

    pub fn reserve(&self, bytes: usize) -> Result<()> {
        self.used
            .try_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                used.checked_add(bytes).filter(|next| *next <= self.limit)
            })
            .map(|_| ())
            .map_err(|_| anyhow::anyhow!("Ledger budget exceeded"))
    }

    pub fn release(&self, bytes: usize) -> Result<()> {
        self.used
            .try_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                used.checked_sub(bytes)
            })
            .map(|_| ())
            .map_err(|_| anyhow::anyhow!("Ledger budget accounting underflow"))
    }

    pub fn used(&self) -> usize {
        self.used.load(Ordering::Acquire)
    }

    pub fn limit_remaining(&self) -> usize {
        self.limit.saturating_sub(self.used())
    }
}

pub struct Ledger {
    pub run_id: Id,
    lanes: Vec<Mutex<Lane>>,
    budget: Arc<Budget>,
    retire_on_commit: bool,
    committed_count: AtomicUsize,
    acknowledged_count: AtomicUsize,
}

impl Ledger {
    pub fn required_bytes(count: usize) -> Result<usize> {
        count
            .checked_mul(ENTRY_BUDGET_BYTES)
            .context("Ledger allocation size overflow")
    }

    pub fn new(
        run_id: Id,
        budget: Arc<Budget>,
        lane_count: usize,
        retire_on_commit: bool,
    ) -> Result<Self> {
        ensure!(lane_count > 0, "At least one ledger lane is required");
        let mut lanes = Vec::new();
        lanes.try_reserve_exact(lane_count)?;
        lanes.resize_with(lane_count, || Mutex::new(Lane::default()));
        Ok(Self {
            run_id,
            lanes,
            budget,
            retire_on_commit,
            committed_count: AtomicUsize::new(0),
            acknowledged_count: AtomicUsize::new(0),
        })
    }

    fn lane(&self, sequence: usize) -> Result<&Mutex<Lane>> {
        let index = sequence % self.lanes.len();
        self.lanes.get(index).context("Ledger lane is unavailable")
    }

    fn is_retired(&self, lane: &Lane, sequence: usize) -> Result<bool> {
        Ok(lane
            .retirement
            .contains(u64::try_from(sequence / self.lanes.len())?))
    }

    fn retire(&self, lane: &mut Lane, sequence: usize) -> Result<()> {
        lane.retirement
            .retire(u64::try_from(sequence / self.lanes.len())?, &self.budget)
    }

    fn retire_entry(&self, lane: &mut Lane, sequence: usize) -> Result<()> {
        self.retire(lane, sequence)?;
        let entry = lane
            .entries
            .remove(&sequence)
            .context("Active ledger entry disappeared")?;
        ensure!(entry.committed_ns.is_some(), "Retired entry lacks commit");
        self.budget.release(ENTRY_BUDGET_BYTES)
    }

    pub fn start(&self, sequence: usize, at: u64) -> Result<()> {
        let lane = self.lane(sequence)?;
        let mut lane = lane
            .lock()
            .map_err(|_| anyhow::anyhow!("Ledger lane lock poisoned"))?;
        ensure!(
            !self.is_retired(&lane, sequence)?,
            "Business sequence was already completed"
        );
        ensure!(
            !lane.entries.contains_key(&sequence),
            "Business identity submitted twice"
        );
        self.budget.reserve(ENTRY_BUDGET_BYTES)?;
        if let Err(error) = lane.entries.try_reserve(1) {
            self.budget.release(ENTRY_BUDGET_BYTES)?;
            return Err(error.into());
        }
        lane.entries.insert(
            sequence,
            Entry {
                sequence,
                started_ns: Some(at),
                ..Entry::default()
            },
        );
        Ok(())
    }

    pub fn commit(&self, sequence: usize, id: String, at: u64) -> Result<()> {
        let lane = self.lane(sequence)?;
        let mut lane = lane
            .lock()
            .map_err(|_| anyhow::anyhow!("Ledger lane lock poisoned"))?;
        ensure!(
            !self.is_retired(&lane, sequence)?,
            "Duplicate commit sequence"
        );
        let entry = lane
            .entries
            .get_mut(&sequence)
            .context("Commit outside active ledger")?;
        let started = entry.started_ns.context("Commit without send start")?;
        ensure!(at >= started, "Commit timestamp precedes send start");
        ensure!(entry.committed_id.is_none(), "Duplicate commit sequence");
        entry.committed_id = Some(id);
        entry.committed_ns = Some(at);
        self.committed_count.fetch_add(1, Ordering::AcqRel);
        if self.retire_on_commit {
            self.retire_entry(&mut lane, sequence)?;
        }
        Ok(())
    }

    pub fn committed(&self, sequence: usize) -> Result<bool> {
        let lane = self.lane(sequence)?;
        let lane = lane
            .lock()
            .map_err(|_| anyhow::anyhow!("Ledger lane lock poisoned"))?;
        let entry = lane
            .entries
            .get(&sequence)
            .context("Commit outside ledger")?;
        Ok(entry.committed_ns.is_some() && entry.committed_id.is_some())
    }

    pub fn receive(&self, sequence: usize, id: String, at: u64) -> Result<()> {
        let lane = self.lane(sequence)?;
        let mut lane = lane
            .lock()
            .map_err(|_| anyhow::anyhow!("Ledger lane lock poisoned"))?;
        ensure!(
            !self.is_retired(&lane, sequence)?,
            "Duplicate delivery sequence"
        );
        let entry = lane
            .entries
            .get_mut(&sequence)
            .context("Delivery outside active ledger")?;
        let started = entry.started_ns.context("Delivery without send start")?;
        let committed = entry
            .committed_ns
            .context("Delivery before committed timestamp")?;
        let committed_id = entry
            .committed_id
            .as_ref()
            .context("Delivery before committed identity")?;
        ensure!(
            committed >= started && at >= committed,
            "Delivery timestamp is out of order"
        );
        ensure!(entry.received_id.is_none(), "Duplicate delivery sequence");
        ensure!(
            *committed_id == id,
            "Delivery differs from committed identity"
        );
        entry.received_id = Some(id);
        entry.received_ns = Some(at);
        Ok(())
    }

    pub fn ack(&self, sequence: usize, at: u64) -> Result<()> {
        let lane = self.lane(sequence)?;
        let mut lane = lane
            .lock()
            .map_err(|_| anyhow::anyhow!("Ledger lane lock poisoned"))?;
        ensure!(!self.is_retired(&lane, sequence)?, "Duplicate ACK sequence");
        let entry = lane
            .entries
            .get_mut(&sequence)
            .context("ACK outside active ledger")?;
        let received = entry.received_ns.context("ACK without delivery")?;
        ensure!(at >= received, "ACK timestamp precedes delivery");
        ensure!(entry.acknowledged_ns.is_none(), "Duplicate ACK sequence");
        entry.acknowledged_ns = Some(at);
        self.acknowledged_count.fetch_add(1, Ordering::AcqRel);
        self.retire_entry(&mut lane, sequence)
    }

    pub fn entry_count(&self) -> Result<usize> {
        self.lanes.iter().try_fold(0_usize, |count, lane| {
            let lane = lane
                .lock()
                .map_err(|_| anyhow::anyhow!("Ledger lane lock poisoned"))?;
            count
                .checked_add(lane.entries.len())
                .context("Ledger entry count overflow")
        })
    }

    pub fn complete_send_only(&self) -> Result<()> {
        ensure!(self.entry_count()? == 0, "Uncommitted send entries remain");
        ensure!(
            self.committed_count.load(Ordering::Acquire) > 0,
            "No messages were committed"
        );
        Ok(())
    }

    pub fn complete(&self) -> Result<()> {
        ensure!(
            self.entry_count()? == 0,
            "Unacknowledged ledger entries remain"
        );
        ensure!(
            self.acknowledged_count.load(Ordering::Acquire) > 0,
            "No messages were acknowledged"
        );
        Ok(())
    }
}

pub fn payload(run: Id, sequence: usize, size: usize) -> Result<(Vec<u8>, [u8; 8])> {
    ensure!((32..=256 * 1024).contains(&size), "Invalid message size");
    let sequence = u64::try_from(sequence)?.to_be_bytes();
    let mut body = Vec::new();
    body.try_reserve_exact(size)?;
    body.extend_from_slice(run.as_bytes());
    body.extend_from_slice(&sequence);
    body.extend_from_slice(TAG);
    body.resize(size, 0x5a);
    Ok((body, sequence))
}

pub fn message(run: Id, sequence: usize, size: usize) -> Result<Message> {
    let (body, key) = payload(run, sequence, size)?;
    Ok(Message::new(body).key(bytes::Bytes::copy_from_slice(&key)))
}

pub fn sequence(run: Id, key: Option<&[u8]>, body: &[u8], size: usize) -> Result<usize> {
    let key: [u8; 8] = key
        .context("Missing delivery key")?
        .try_into()
        .context("Invalid key size")?;
    ensure!(body.len() == size, "Payload size mismatch");
    ensure!(
        body.get(..16) == Some(run.as_bytes().as_slice()),
        "Delivery belongs to another run"
    );
    ensure!(
        body.get(16..24) == Some(key.as_slice()) && body.get(24..32) == Some(TAG),
        "Payload identity mismatch"
    );
    ensure!(
        body.get(32..)
            .is_some_and(|tail| tail.iter().all(|byte| *byte == 0x5a)),
        "Payload content mismatch"
    );
    Ok(usize::try_from(u64::from_be_bytes(key))?)
}

#[derive(Debug, Serialize)]
pub struct Latency {
    pub samples: usize,
    pub p50_ns: u64,
    pub p95_ns: u64,
    pub p99_ns: u64,
    pub p999_ns: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shards_merge_in_sequence_order_and_detect_duplicate_corrupt_receipts() {
        let ledger = Ledger::new(
            Id::new_v7().unwrap(),
            Arc::new(Budget::new(16_384)),
            4,
            false,
        )
        .unwrap();
        ledger.start(2, 1).unwrap();
        ledger.start(1, 2).unwrap();
        ledger.commit(2, "id-2".into(), 3).unwrap();
        assert!(ledger.receive(2, "wrong".into(), 4).is_err());
        ledger.receive(2, "id-2".into(), 4).unwrap();
        ledger.ack(2, 5).unwrap();
        assert!(ledger.receive(2, "id-2".into(), 6).is_err());
        ledger.commit(1, "id-1".into(), 3).unwrap();
        ledger.receive(1, "id-1".into(), 4).unwrap();
        ledger.ack(1, 5).unwrap();
        ledger.complete().unwrap();
        assert_eq!(ledger.entry_count().unwrap(), 0);
    }

    #[test]
    fn receive_requires_commit_and_monotonic_commit_delivery_timestamps() {
        let ledger = Ledger::new(
            Id::new_v7().unwrap(),
            Arc::new(Budget::new(16_384)),
            2,
            false,
        )
        .unwrap();
        ledger.start(0, 10).unwrap();
        assert!(ledger.receive(0, "message-0".into(), 12).is_err());
        ledger.commit(0, "message-0".into(), 20).unwrap();
        assert!(ledger.receive(0, "message-0".into(), 19).is_err());
        ledger.receive(0, "message-0".into(), 21).unwrap();
        ledger.ack(0, 22).unwrap();
        ledger.complete().unwrap();
    }

    #[test]
    fn completed_sequences_are_evicted_but_duplicates_remain_rejected() {
        let budget = Arc::new(Budget::new(
            ENTRY_BUDGET_BYTES + RETIRED_INTERVAL_BUDGET_BYTES,
        ));
        let send_only = Ledger::new(Id::new_v7().unwrap(), budget.clone(), 1, true).unwrap();
        for sequence in 0..20_000 {
            send_only.start(sequence, sequence as u64).unwrap();
            send_only
                .commit(sequence, format!("send-{sequence}"), sequence as u64)
                .unwrap();
            assert_eq!(send_only.entry_count().unwrap(), 0);
        }
        assert!(send_only.start(0, 30_000).is_err());
        assert!(send_only.commit(0, "send-0".into(), 30_000).is_err());

        let full_chain = Ledger::new(Id::new_v7().unwrap(), budget, 1, false).unwrap();
        for sequence in 0..20_000 {
            let at = sequence as u64;
            full_chain.start(sequence, at).unwrap();
            full_chain
                .commit(sequence, format!("full-{sequence}"), at)
                .unwrap();
            full_chain
                .receive(sequence, format!("full-{sequence}"), at)
                .unwrap();
            full_chain.ack(sequence, at).unwrap();
            assert_eq!(full_chain.entry_count().unwrap(), 0);
        }
        assert!(full_chain.receive(0, "full-0".into(), 30_000).is_err());
        assert!(full_chain.ack(0, 30_000).is_err());
    }

    #[test]
    fn coalesced_retirement_bounds_stalled_gaps_and_reclaims_budget() {
        for descending in [false, true] {
            let budget = Arc::new(Budget::new(
                2 * ENTRY_BUDGET_BYTES + RETIRED_INTERVAL_BUDGET_BYTES,
            ));
            let ledger = Ledger::new(Id::new_v7().unwrap(), budget.clone(), 1, false).unwrap();
            ledger.start(0, 0).unwrap();
            let sequences: Box<dyn Iterator<Item = usize>> = if descending {
                Box::new((1..=20_000).rev())
            } else {
                Box::new(1..=20_000)
            };
            for sequence in sequences {
                let at = u64::try_from(sequence).unwrap();
                ledger.start(sequence, at).unwrap();
                let id = format!("gap-{sequence}");
                ledger.commit(sequence, id.clone(), at).unwrap();
                ledger.receive(sequence, id, at).unwrap();
                ledger.ack(sequence, at).unwrap();
                let lane = ledger.lane(sequence).unwrap().lock().unwrap();
                assert!(lane.retirement.interval_count() <= 1);
                assert!(budget.used() <= 2 * ENTRY_BUDGET_BYTES + RETIRED_INTERVAL_BUDGET_BYTES);
            }
            assert!(ledger.receive(10_000, "gap-10000".into(), 30_000).is_err());
            assert_eq!(
                budget.used(),
                ENTRY_BUDGET_BYTES + RETIRED_INTERVAL_BUDGET_BYTES
            );
            let lane = ledger.lane(0).unwrap();
            let lane = lane.lock().unwrap();
            assert_eq!(lane.retirement.interval_count(), 1);
            assert_eq!(
                lane.retirement.charged_bytes(),
                RETIRED_INTERVAL_BUDGET_BYTES
            );
            drop(lane);
            let id = "gap-0".to_owned();
            ledger.commit(0, id.clone(), 30_000).unwrap();
            ledger.receive(0, id, 30_000).unwrap();
            ledger.ack(0, 30_000).unwrap();
            let lane = ledger.lane(0).unwrap().lock().unwrap();
            assert_eq!(lane.retirement.retired_through(), Some(20_000));
            assert_eq!(lane.retirement.interval_count(), 0);
            drop(lane);
            assert_eq!(budget.used(), 0);
        }
    }

    #[test]
    fn payload_verification_rejects_wrong_run_sequence_size_and_fill() {
        let run = Id::new_v7().unwrap();
        let (body, key) = payload(run, 3, 1024).unwrap();
        assert_eq!(sequence(run, Some(&key), &body, 1024).unwrap(), 3);
        assert!(sequence(Id::new_v7().unwrap(), Some(&key), &body, 1024).is_err());
        assert!(sequence(run, Some(&4_u64.to_be_bytes()), &body, 1024).is_err());
        assert!(sequence(run, Some(&key), &body, 1023).is_err());
        assert!(payload(run, 0, 31).is_err());
    }

    #[test]
    fn ledger_budget_size_uses_checked_arithmetic() {
        assert!(Ledger::required_bytes(usize::MAX).is_err());
    }
}
