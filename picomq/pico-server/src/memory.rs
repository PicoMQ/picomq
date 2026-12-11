use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};

use lru::LruCache;
use s3stream::{Budget, Stream};

use crate::producers::Producers;
use crate::types::StreamBatch;

const TAIL_MAX_BYTES: usize = 4 * 1024 * 1024;
const TAIL_MAX_RECORDS: usize = 4096;
const ENTRY_BYTES: usize = 512;

pub const DEFAULT_LOG_MEMORY_BYTES: usize = 256 * 1024 * 1024;

#[derive(Default)]
pub(crate) struct TailCache {
    recent: VecDeque<StreamBatch>,
    recent_bytes: usize,
    recent_records: usize,
}

impl TailCache {
    fn record_append(&mut self, batches: &[StreamBatch]) {
        let Some(first) = batches.first() else {
            return;
        };

        if let Some(last) = self.recent.back() {
            let expected = last.last_offset;
            if first.base_offset < expected {
                return;
            }
            if first.base_offset > expected {
                self.reset();
            }
        }

        for batch in batches {
            self.recent_bytes += batch.payload.len();
            self.recent_records += batch.count as usize;
            self.recent.push_back(batch.clone());
        }

        while self.recent.len() > 1
            && (self.recent_records > TAIL_MAX_RECORDS || self.recent_bytes > TAIL_MAX_BYTES)
        {
            if let Some(dropped) = self.recent.pop_front() {
                self.recent_bytes -= dropped.payload.len();
                self.recent_records -= dropped.count as usize;
            }
        }
    }

    fn tail_batches(&self, start: u64) -> Option<Vec<StreamBatch>> {
        let first = self.recent.front()?.base_offset;
        let last = self.recent.back()?.last_offset;
        if start < first || start >= last {
            return None;
        }

        Some(
            self.recent
                .iter()
                .filter(|b| b.last_offset > start)
                .cloned()
                .collect(),
        )
    }

    fn reset(&mut self) {
        self.recent.clear();
        self.recent_bytes = 0;
        self.recent_records = 0;
    }
}

pub(crate) struct Entry {
    accounted: AtomicUsize,
    tail: Mutex<TailCache>,
    last_timestamp_ms: Mutex<Option<i64>>,
    stream: Mutex<Option<Weak<dyn Stream>>>,
    producers: Mutex<Option<Arc<tokio::sync::Mutex<Producers>>>>,
}

impl Entry {
    fn new() -> Self {
        Self {
            accounted: AtomicUsize::new(ENTRY_BYTES),
            tail: Mutex::new(TailCache::default()),
            last_timestamp_ms: Mutex::new(None),
            stream: Mutex::new(None),
            producers: Mutex::new(None),
        }
    }

    /// Drops what was kept for another handle of the stream. A handle is
    /// replaced when its shard is served at a new epoch, which another node
    /// may have written and trimmed in between, and after an append fails,
    /// which may have left state for records that were never durable.
    pub(crate) fn reset_for(&self, stream: &Arc<dyn Stream>) {
        let handle = Arc::downgrade(stream);
        let mut current = self.stream.lock().unwrap();
        if current.as_ref().is_some_and(|kept| kept.ptr_eq(&handle)) {
            return;
        }

        self.reset();
        *current = Some(handle);
    }

    pub(crate) fn reset(&self) {
        self.tail.lock().unwrap().reset();
        *self.last_timestamp_ms.lock().unwrap() = None;
        *self.producers.lock().unwrap() = None;
    }

    pub(crate) fn clear_tail(&self) {
        self.tail.lock().unwrap().reset();
    }

    fn has_tail(&self) -> bool {
        self.tail.lock().unwrap().recent_bytes > 0
    }

    pub(crate) fn record_append(&self, batches: &[StreamBatch]) {
        self.tail.lock().unwrap().record_append(batches);
    }

    pub(crate) fn tail_batches(&self, start: u64) -> Option<Vec<StreamBatch>> {
        self.tail.lock().unwrap().tail_batches(start)
    }

    pub(crate) fn last_timestamp(&self) -> Option<i64> {
        *self.last_timestamp_ms.lock().unwrap()
    }

    pub(crate) fn record_timestamp(&self, timestamp_ms: i64) {
        let mut last = self.last_timestamp_ms.lock().unwrap();
        *last = Some(last.map_or(timestamp_ms, |l| l.max(timestamp_ms)));
    }

    pub(crate) fn producers(&self, end: u64) -> Arc<tokio::sync::Mutex<Producers>> {
        self.producers
            .lock()
            .unwrap()
            .get_or_insert_with(|| Arc::new(tokio::sync::Mutex::new(Producers::unread(end))))
            .clone()
    }

    fn bytes(&self) -> usize {
        let tail = self.tail.lock().unwrap().recent_bytes;
        let producers = self.producers.lock().unwrap();
        let producers = producers
            .as_ref()
            .and_then(|producers| producers.try_lock().ok().map(|held| held.bytes()))
            .unwrap_or(0);

        ENTRY_BYTES + tail + producers
    }
}

struct Table {
    entries: LruCache<u64, Arc<Entry>>,
    tails: LruCache<u64, ()>,
    bytes: usize,
}

/// The entries of the logs a node serves, by stream, held to a byte budget.
/// Tails go first, the least recently written first: a tail only saves a
/// read of records, while a log's producer state costs a read of its log
/// to get back. Whole entries go next, the least recently used first, and
/// never one a request holds.
pub(crate) struct LogMemory {
    limit: usize,
    table: Mutex<Table>,
}

impl LogMemory {
    pub(crate) fn budget(&self) -> Budget {
        Budget {
            used: self.table.lock().unwrap().bytes as u64,
            limit: self.limit as u64,
        }
    }

    pub(crate) fn new(limit: usize) -> Self {
        Self {
            limit,
            table: Mutex::new(Table {
                entries: LruCache::unbounded(),
                tails: LruCache::unbounded(),
                bytes: 0,
            }),
        }
    }

    pub(crate) fn get(&self, stream_id: u64) -> Arc<Entry> {
        let mut table = self.table.lock().unwrap();
        if let Some(entry) = table.entries.get(&stream_id) {
            return entry.clone();
        }

        let entry = Arc::new(Entry::new());
        table.entries.put(stream_id, entry.clone());
        table.bytes += ENTRY_BYTES;
        self.evict(&mut table);
        entry
    }

    pub(crate) fn account(&self, stream_id: u64) {
        let mut table = self.table.lock().unwrap();
        let Some(entry) = table.entries.peek(&stream_id) else {
            return;
        };
        let after = entry.bytes();
        let before = entry.accounted.swap(after, Ordering::Relaxed);
        let tail = entry.has_tail();

        table.bytes = table.bytes - before + after;
        match tail {
            true => table.tails.put(stream_id, ()),
            false => table.tails.pop(&stream_id),
        };
        self.evict(&mut table);
    }

    pub(crate) fn remove(&self, stream_id: u64) {
        let mut table = self.table.lock().unwrap();
        if let Some(entry) = table.entries.pop(&stream_id) {
            table.bytes -= entry.accounted.load(Ordering::Relaxed);
        }
        table.tails.pop(&stream_id);
    }

    pub(crate) fn clear(&self) {
        let mut table = self.table.lock().unwrap();
        table.entries.clear();
        table.tails.clear();
        table.bytes = 0;
    }

    fn evict(&self, table: &mut Table) {
        while table.bytes > self.limit {
            let Table {
                entries,
                tails,
                bytes,
            } = table;
            if let Some((stream_id, ())) = tails.pop_lru() {
                if let Some(entry) = entries.peek(&stream_id) {
                    entry.clear_tail();
                    let after = entry.bytes();
                    let before = entry.accounted.swap(after, Ordering::Relaxed);
                    *bytes = *bytes - before + after;
                }
                continue;
            }

            let idle = table
                .entries
                .iter()
                .rev()
                .find(|(_, entry)| Arc::strong_count(entry) == 1)
                .map(|(stream_id, _)| *stream_id);
            let Some(stream_id) = idle else {
                return;
            };
            if let Some(entry) = table.entries.pop(&stream_id) {
                table.bytes -= entry.accounted.load(Ordering::Relaxed);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;

    fn batch(base_offset: u64, bytes: usize) -> StreamBatch {
        StreamBatch {
            base_offset,
            last_offset: base_offset + 1,
            count: 1,
            payload: Bytes::from(vec![0u8; bytes]),
        }
    }

    fn count(memory: &LogMemory) -> usize {
        memory.table.lock().unwrap().entries.len()
    }

    #[test]
    fn a_log_has_one_entry() {
        let memory = LogMemory::new(usize::MAX);
        assert!(Arc::ptr_eq(&memory.get(7), &memory.get(7)));
        assert!(!Arc::ptr_eq(&memory.get(7), &memory.get(8)));
    }

    #[test]
    fn the_least_recently_used_entries_go_when_the_budget_is_spent() {
        let memory = LogMemory::new(3 * ENTRY_BYTES);
        for stream_id in 0..3 {
            memory.get(stream_id);
        }
        memory.get(0);

        memory.get(3);

        assert_eq!(count(&memory), 3);
        let table = memory.table.lock().unwrap();
        assert!(table.entries.contains(&0));
        assert!(!table.entries.contains(&1));
    }

    #[test]
    fn an_entry_a_request_holds_is_never_dropped() {
        let memory = LogMemory::new(ENTRY_BYTES);
        let in_use = memory.get(0);

        memory.get(1);
        memory.get(2);

        assert!(Arc::ptr_eq(&in_use, &memory.get(0)));
        assert_eq!(count(&memory), 2);
    }

    #[test]
    fn tails_go_before_any_logs_state() {
        let memory = LogMemory::new(4 * ENTRY_BYTES);
        let quiet = memory.get(0);
        let busy = memory.get(1);
        busy.record_append(&[batch(0, 4 * ENTRY_BYTES)]);
        drop((quiet, busy));

        memory.account(1);

        assert_eq!(count(&memory), 2);
        assert!(memory.get(1).tail_batches(0).is_none());
    }

    #[test]
    fn a_log_whose_state_does_not_fit_goes_once_no_tail_is_left() {
        let memory = LogMemory::new(2 * ENTRY_BYTES);
        memory.get(0).record_append(&[batch(0, ENTRY_BYTES)]);
        memory.account(0);

        memory.get(1);
        memory.get(2);

        assert_eq!(count(&memory), 2);
        let table = memory.table.lock().unwrap();
        assert!(!table.entries.contains(&0));
        assert!(table.tails.is_empty());
    }

    #[test]
    fn the_tail_keeps_the_newest_batches_in_order() {
        let mut tail = TailCache::default();
        tail.record_append(&[batch(0, 1), batch(1, 1)]);
        assert_eq!(tail.tail_batches(1).unwrap().len(), 1);
        assert!(tail.tail_batches(2).is_none());

        tail.record_append(&[batch(0, 1)]);
        assert_eq!(tail.recent_records, 2);

        tail.record_append(&[batch(10, 1)]);
        assert!(tail.tail_batches(0).is_none());
        assert_eq!(tail.tail_batches(10).unwrap()[0].base_offset, 10);
    }
}
