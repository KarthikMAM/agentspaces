//! Demultiplexes parallel subagent streams by `toolCallId` or `sessionId`.
//!
//! Each normalizer session can fan out into multiple concurrent subagent streams.
//! The [`Demuxer`] assigns and tracks a unique [`StreamId`] for each distinct
//! producer key, correlating child streams back to their parent via
//! `parent_stream`. It also maintains per-stream causal sequence counters so each
//! stream's events carry contiguous per-stream ordering (NOT the global seq —
//! that is assigned by the writer on mpsc-dequeue).

use std::collections::HashMap;

use agentspaces_core::StreamId;

/// Assigns and tracks [`StreamId`] values and per-stream sequence counters.
///
/// The root stream (the primary agent turn) receives [`StreamId(0)`]. Each
/// distinct subagent key (a `toolCallId` or spawned `sessionId`) is assigned a
/// fresh [`StreamId`] on first observation, with its `parent_stream` pointing at
/// the stream that spawned it.
///
/// # Invariants
/// - A given key always resolves to the same [`StreamId`] within a session.
/// - Each stream has an independent causal sequence starting at 0.
/// - The sequence counter increments only for durable events on that stream.
#[derive(Clone, Debug)]
pub struct Demuxer {
    next_id: i64,
    streams: HashMap<String, StreamId>,
    seq_counters: HashMap<StreamId, u64>,
}

impl Demuxer {
    /// Creates a new demuxer with the root stream pre-allocated at id 0.
    #[must_use]
    pub fn new() -> Self {
        let mut seq_counters = HashMap::new();
        seq_counters.insert(StreamId(0), 0);

        Self {
            next_id: 1,
            streams: HashMap::new(),
            seq_counters,
        }
    }

    /// Returns the root stream identifier for the primary agent turn.
    #[must_use]
    pub fn root_stream(&self) -> StreamId {
        StreamId(0)
    }

    /// Resolves a subagent key to its [`StreamId`], allocating a new one on first
    /// observation.
    ///
    /// # Parameters
    /// - `key`: the `toolCallId` or spawned `sessionId` identifying the subagent.
    ///
    /// # Returns
    /// The stable [`StreamId`] for this key.
    pub fn resolve(&mut self, key: &str) -> StreamId {
        if let Some(&id) = self.streams.get(key) {
            return id;
        }

        let id = StreamId(self.next_id);
        self.next_id += 1;
        self.streams.insert(key.to_owned(), id);
        self.seq_counters.insert(id, 0);
        id
    }

    /// Returns the parent stream for a subagent key.
    ///
    /// All subagent streams have the root stream as their parent, since ACP
    /// subagents are spawned from the primary agent turn.
    ///
    /// # Parameters
    /// - `key`: the subagent key to look up.
    ///
    /// # Returns
    /// `Some(root_stream)` when `key` is a known subagent, `None` for the root.
    #[must_use]
    pub fn parent_of(&self, key: &str) -> Option<StreamId> {
        if self.streams.contains_key(key) {
            return Some(self.root_stream());
        }

        None
    }

    /// Returns and increments the per-stream causal sequence counter.
    ///
    /// Each stream maintains its own counter starting at 0, so per-stream
    /// sequences are contiguous (no gaps from other streams' events).
    ///
    /// # Parameters
    /// - `stream_id`: the stream to advance the counter for.
    ///
    /// # Returns
    /// The current sequence number (pre-increment value).
    pub fn next_stream_seq(&mut self, stream_id: StreamId) -> u64 {
        let counter = self.seq_counters.entry(stream_id).or_insert(0);
        let seq = *counter;
        *counter += 1;

        seq
    }
}

impl Default for Demuxer {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::Demuxer;
    use agentspaces_core::StreamId;

    #[test]
    fn root_stream_is_zero() {
        let demuxer = Demuxer::new();

        assert_eq!(demuxer.root_stream(), StreamId(0));
    }

    #[test]
    fn resolve_assigns_distinct_ids_to_distinct_keys() {
        let mut demuxer = Demuxer::new();

        let a = demuxer.resolve("tool-call-a");
        let b = demuxer.resolve("tool-call-b");

        assert_ne!(a, b);
        assert_eq!(a, StreamId(1));
        assert_eq!(b, StreamId(2));
    }

    #[test]
    fn resolve_returns_stable_id_for_same_key() {
        let mut demuxer = Demuxer::new();

        let first = demuxer.resolve("key-x");
        let second = demuxer.resolve("key-x");

        assert_eq!(first, second);
    }

    #[test]
    fn parent_of_returns_root_for_known_subagent() {
        let mut demuxer = Demuxer::new();
        demuxer.resolve("sub-1");

        let parent = demuxer.parent_of("sub-1");

        assert_eq!(parent, Some(StreamId(0)));
    }

    #[test]
    fn parent_of_returns_none_for_unknown_key() {
        let demuxer = Demuxer::new();

        let parent = demuxer.parent_of("unknown");

        assert_eq!(parent, None);
    }

    #[test]
    fn default_creates_the_same_state_as_new() {
        let from_new = Demuxer::new();
        let from_default = Demuxer::default();

        assert_eq!(from_new.root_stream(), from_default.root_stream());
    }

    #[test]
    fn next_stream_seq_starts_at_zero_per_stream() {
        let mut demuxer = Demuxer::new();
        let a = demuxer.resolve("call-a");
        let b = demuxer.resolve("call-b");

        assert_eq!(demuxer.next_stream_seq(a), 0);
        assert_eq!(demuxer.next_stream_seq(b), 0);
    }

    #[test]
    fn next_stream_seq_increments_independently_per_stream() {
        let mut demuxer = Demuxer::new();
        let a = demuxer.resolve("call-a");
        let b = demuxer.resolve("call-b");

        assert_eq!(demuxer.next_stream_seq(a), 0);
        assert_eq!(demuxer.next_stream_seq(a), 1);
        assert_eq!(demuxer.next_stream_seq(b), 0);
        assert_eq!(demuxer.next_stream_seq(a), 2);
        assert_eq!(demuxer.next_stream_seq(b), 1);
    }

    #[test]
    fn root_stream_seq_starts_at_zero() {
        let mut demuxer = Demuxer::new();
        let root = demuxer.root_stream();

        assert_eq!(demuxer.next_stream_seq(root), 0);
        assert_eq!(demuxer.next_stream_seq(root), 1);
    }

    #[test]
    fn interleaved_streams_maintain_contiguous_per_stream_seq() {
        let mut demuxer = Demuxer::new();
        let a = demuxer.resolve("call-a");
        let b = demuxer.resolve("call-b");

        // Interleave: a, b, a, b, a
        let seqs: Vec<(StreamId, u64)> = vec![
            (a, demuxer.next_stream_seq(a)),
            (b, demuxer.next_stream_seq(b)),
            (a, demuxer.next_stream_seq(a)),
            (b, demuxer.next_stream_seq(b)),
            (a, demuxer.next_stream_seq(a)),
        ];

        // Stream A: 0, 1, 2 (contiguous)
        assert_eq!(seqs[0], (StreamId(1), 0));
        assert_eq!(seqs[2], (StreamId(1), 1));
        assert_eq!(seqs[4], (StreamId(1), 2));

        // Stream B: 0, 1 (contiguous)
        assert_eq!(seqs[1], (StreamId(2), 0));
        assert_eq!(seqs[3], (StreamId(2), 1));
    }
}
