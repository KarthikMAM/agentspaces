//! The seam traits the I/O crates implement, plus their parameter and result
//! types and the runtime-agnostic cancellation primitive.

use std::time::Duration;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::error::CoreError;
use crate::event::{Card, Event, Seq};
use crate::provider::Provider;
use crate::role::{ProviderSpec, RoleId};
use crate::session::StreamId;
use crate::task::TaskId;
use crate::workflow::{StateId, WorkflowId};

/// A cooperative cancellation token shared across every `core` seam.
///
/// Re-exported from `tokio_util::sync` — a runtime-agnostic synchronization
/// primitive, not the tokio runtime. Constructing, cloning, and cancelling it
/// need no executor; only awaiting `cancelled()` does, and that is driven by the
/// I/O crates. This is `core`'s single sanctioned concurrency-primitive exception
/// to the no-dependency rule.
pub use tokio_util::sync::CancellationToken as CancelToken;

/// Runs a role to completion. Implemented by `crates/server`, called by
/// `crates/mcp` — placing the seam in `core` keeps the crate graph acyclic, so
/// `mcp` calls the trait without depending on `server`.
#[async_trait]
pub trait RoleRunner: Send + Sync {
    /// Runs `role` against `task` with the given `brief`, aborting when `ct` is
    /// cancelled.
    ///
    /// # Errors
    /// Returns [`CoreError::RoleRun`] if the run fails, [`CoreError::Cancelled`]
    /// if `ct` is cancelled before completion, or [`CoreError::Transport`] if the
    /// underlying provider session fails.
    async fn run_role(
        &self,
        task: TaskId,
        role: RoleId,
        brief: String,
        ct: CancelToken,
    ) -> Result<RunOutcome, CoreError>;
}

/// Launches provider sessions. Implemented by `crates/acp`; the documented seam a
/// remote daemon would implement off-host.
pub trait ProviderTransport: Send + 'static {
    /// Launches a provider subprocess per `spec` and returns its session handle.
    ///
    /// # Errors
    /// Returns [`CoreError::Transport`] if the provider cannot be launched (e.g.
    /// the executable is missing or the stdio handshake fails).
    fn launch(&self, spec: &ProviderSpec) -> Result<BoxedSession, CoreError>;
}

/// A launched provider session, owned and driven by a normalizer task.
///
/// `core` keeps this seam abstract: the protocol-specific driving (prompt
/// dispatch, `session/update` streaming, permission handling) lives in the I/O
/// crates, so `Session` exposes only the runtime-agnostic identity the domain
/// layer needs. [`ProviderTransport::launch`] hands back a [`BoxedSession`]; a
/// remote daemon would later implement this seam off-host.
pub trait Session: Send {
    /// The provider-assigned session identifier, correlating cards to a session;
    /// stable for the lifetime of the session.
    fn session_id(&self) -> &str;

    /// The [`Provider`] integration this session was launched against.
    fn provider(&self) -> Provider;
}

/// A boxed [`Session`] trait object returned by [`ProviderTransport::launch`].
pub type BoxedSession = Box<dyn Session>;

/// The durable event-log seam: commit one event and read the feed back.
///
/// One of the three focused store responsibilities (with [`PrefStore`] and
/// [`Archiver`]). Implemented by `crates/store`, consumed by `crates/server` on
/// the feed and ⌘K paths — a feed-only consumer depends on this seam alone, not
/// on preferences or archival.
#[async_trait]
pub trait EventStore: Send + Sync {
    /// Durably commits one event through the single writer, returning its
    /// assigned global seq.
    ///
    /// Non-idempotent: each call appends a new event and assigns a fresh global
    /// seq, so a retried `commit` produces a duplicate row — a caller that may
    /// retry dedups upstream via the `stream_id`/`stream_seq` causal key.
    ///
    /// # Errors
    /// Returns [`CoreError::Store`] if the commit fails and
    /// [`CoreError::Serialization`] if the card or body cannot be encoded.
    async fn commit(&self, cmd: WriteCmd) -> Result<Seq, CoreError>;

    /// Reads one keyset-paginated page of a task's feed, newest first, returning
    /// events with `seq < before` (or the latest page when `before` is `None`).
    ///
    /// # Errors
    /// Returns [`CoreError::Store`] if the read fails. The returned vector is
    /// empty when the task has no events below `before`.
    async fn feed_page(
        &self,
        task: TaskId,
        before: Option<Seq>,
        limit: u16,
    ) -> Result<Vec<Event>, CoreError>;

    /// Computes indexed facet counts for the attention-queue filter bar.
    ///
    /// # Errors
    /// Returns [`CoreError::Store`] if the count query fails.
    async fn facet_counts(&self, filter: &FeedFilter) -> Result<FacetCounts, CoreError>;

    /// Runs an FTS5 (optionally vector-hybrid) search, capped at the query limit.
    ///
    /// # Errors
    /// Returns [`CoreError::Store`] if the search query fails.
    async fn search(&self, query: &SearchQuery) -> Result<SearchHits, CoreError>;

    /// Returns durable events with `seq` strictly greater than `after_seq` in
    /// ascending seq order, bounded by `limit`.
    ///
    /// Designed for SSE reconnect backfill: the client sends its last-received
    /// event id and the server returns the forward gap so no durable event is
    /// missed across a disconnect. The scope is global (not per-task) because
    /// the SSE firehose fans out durable events across all tasks.
    ///
    /// Naturally idempotent: the same `(after_seq, limit)` against an unchanged
    /// store returns the same result set.
    ///
    /// # Errors
    /// Returns [`CoreError::Store`] if the read fails. The returned vector is
    /// empty when no events exist beyond `after_seq`.
    async fn backfill_since(&self, after_seq: Seq, limit: u32) -> Result<Vec<Event>, CoreError>;
}

/// The UI-preference key/value seam for cross-device sync.
///
/// One of the three focused store responsibilities. Kept separate from
/// [`EventStore`] so the theme/density/saved-view sync path depends on this
/// narrow KV interface alone, never on the event log or archival.
#[async_trait]
pub trait PrefStore: Send + Sync {
    /// Reads a stored UI preference value by key for cross-device sync.
    ///
    /// # Errors
    /// Returns [`CoreError::Store`] if the read fails. Returns `Ok(None)` when the
    /// key is absent.
    async fn get_pref(&self, key: &str) -> Result<Option<String>, CoreError>;

    /// Writes a UI preference value for cross-device sync.
    ///
    /// The arguments are `(key, val)` in that order — the universal key-value
    /// `put` convention: `key` is the preference name (e.g. `"theme"`), `val` the
    /// value stored under it. Both are `&str` and adjacent, so a transposed call
    /// writes the value under the wrong key — the order is load-bearing at every
    /// call site.
    ///
    /// Naturally idempotent: writing the same `(key, val)` twice leaves the store
    /// in the same state (last-write-wins PUT semantics), so a retry is safe.
    ///
    /// # Errors
    /// Returns [`CoreError::Store`] if the write fails.
    async fn put_pref(&self, key: &str, val: &str) -> Result<(), CoreError>;
}

/// The hot-to-cold archival seam.
///
/// One of the three focused store responsibilities. Kept separate so the
/// background sweep depends on this single-method interface alone, not on the
/// read/write or preference surfaces.
#[async_trait]
pub trait Archiver: Send + Sync {
    /// Archives tasks idle for longer than `older_than` in bounded, yielding
    /// chunks, honoring `ct`.
    ///
    /// Idempotent: the implementation's crash-safe move-intent journal makes a
    /// re-run replay-safe — a sweep over already-archived tasks is a no-op.
    ///
    /// # Errors
    /// Returns [`CoreError::Store`] if the sweep fails and [`CoreError::Cancelled`]
    /// if `ct` is cancelled mid-sweep.
    async fn archive_idle(
        &self,
        older_than: Duration,
        ct: CancelToken,
    ) -> Result<ArchiveReport, CoreError>;
}

/// The composite durable-store seam — the union of [`EventStore`], [`PrefStore`],
/// and [`Archiver`].
///
/// `crates/store`'s single implementation gains `Store` automatically (via the
/// blanket impl below) by implementing the three focused seams, and
/// `crates/server` consumes whichever it needs: the narrow [`EventStore`] on the
/// feed path, [`PrefStore`] on the cross-device-sync path, [`Archiver`] on the
/// sweep — or this composite behind one `dyn Store` when it needs all three.
pub trait Store: EventStore + PrefStore + Archiver {}

// Blanket impl: any type implementing all three focused seams IS a `Store`, so an
// implementor never writes an empty `impl Store` by hand.
impl<T: EventStore + PrefStore + Archiver> Store for T {}

/// The outcome of running a role to completion.
///
/// Returned by [`RoleRunner::run_role`] and surfaced to the orchestrator, which
/// routes the workflow by matching `outcome` against a [`crate::WfEdge::on`]
/// label.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunOutcome {
    /// The sealed human-readable result summary (returned to the MCP caller).
    pub summary: String,
    /// The route label that selects the next workflow edge (e.g. `"done"`).
    ///
    /// Deliberately a raw `String`, NOT an id newtype: it is matched for equality
    /// against [`crate::WfEdge::on`], and `RunOutcome` lives in the
    /// stability-confined `RoleRunner` seam (`crates/mcp`/`crates/acp` consume
    /// it). The routing invariant `run_outcome.outcome == edge.on` requires both
    /// ends to share one type, so the outcome/route label is the single domain
    /// identifier left a raw `String` by design — every other domain id is a
    /// newtype.
    pub outcome: String,
}

/// A command to durably persist one event through the single-writer store.
///
/// Producers (the normalizers) send a `WriteCmd` over the writer's bounded mpsc
/// carrying the `stream_id`, the per-stream causal send order, and the raw body —
/// but NOT a global seq, which the writer assigns on dequeue. `body` uses
/// `serde_bytes` to keep the payload compact over the wire.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WriteCmd {
    /// The [`TaskId`] this event belongs to, correlating it with the owning task
    /// in the store.
    pub task: TaskId,
    /// The [`StreamId`] this event belongs to, demultiplexing parallel subagent
    /// streams within one task.
    pub stream_id: StreamId,
    /// The parent stream that spawned this stream, or `None` for a top-level
    /// stream. Present only when this event belongs to a subagent stream.
    pub parent_stream: Option<StreamId>,
    /// The per-stream causal send order assigned by the normalizer. This is NOT
    /// the global [`Seq`]; the single writer assigns the global seq on dequeue.
    pub stream_seq: u64,
    /// The event timestamp expressed as microseconds since the Unix epoch.
    pub ts_micros: i64,
    /// The normalized [`Card`] payload representing the event's UI-facing
    /// content.
    pub card: Card,
    /// The optional raw body bytes that the writer compresses and
    /// content-addresses into the store's `bodies` table.
    #[serde(with = "serde_bytes", default)]
    pub body: Option<Vec<u8>>,
}

/// A filter over the task feed and attention queue.
///
/// Every field is an optional facet; `None` (or an empty `tags`) means "do not
/// constrain on this facet". Workflow is one more facet, never a board axis.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FeedFilter {
    /// Constrains the feed to tasks running this [`WorkflowId`].
    pub workflow: Option<WorkflowId>,
    /// Constrains the feed to tasks currently occupying this [`StateId`] within
    /// their workflow.
    pub state: Option<StateId>,
    /// Constrains the feed to tasks carrying all of these tags. Tags are
    /// open-vocabulary user labels, not domain identifiers, so they stay raw
    /// `String`s.
    pub tags: Vec<String>,
    /// Constrains the feed to tasks matching this autopilot setting, where
    /// `true` means auto-approve and `false` means gate for operator review.
    pub autopilot: Option<bool>,
}

/// One facet value and its (approximate) count.
///
/// Counts come from a fetch-N+1 / capped scan, never an exact `COUNT(*)`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FacetCount {
    /// The facet value: a workflow id, a state id, OR a tag, depending on which
    /// facet group this count belongs to. Deliberately a raw `String`, not a
    /// [`WorkflowId`]/[`StateId`] newtype, because one `FacetCount` type serves
    /// all three heterogeneous facet kinds — no single id newtype fits.
    pub value: String,
    /// The number of matching tasks for this value.
    pub count: u64,
}

/// Indexed facet counts for the attention-queue filter bar.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FacetCounts {
    /// The counts grouped by [`WorkflowId`], one entry per distinct workflow
    /// appearing in the filtered task set.
    pub workflows: Vec<FacetCount>,
    /// The counts grouped by [`StateId`], one entry per distinct workflow state
    /// appearing in the filtered task set.
    pub states: Vec<FacetCount>,
    /// The counts grouped by tag string, one entry per distinct tag appearing in
    /// the filtered task set.
    pub tags: Vec<FacetCount>,
}

/// Which kind of entity a search hit refers to.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum SearchKind {
    /// A task-title hit (from `tasks_fts`).
    Task,
    /// An event-body hit (from `events_fts`).
    Event,
}

/// A ⌘K search request.
///
/// Drives the server `/search` endpoint: FTS5-ranked, `limit`-capped, grouped by
/// kind. An empty `kinds` means "search all kinds".
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SearchQuery {
    /// The raw query text entered by the user, passed directly to the FTS5
    /// engine.
    pub text: String,
    /// The entity kinds to search; an empty vector means all
    /// [`SearchKind`] variants are included.
    pub kinds: Vec<SearchKind>,
    /// The maximum number of hits to return per kind, bounding the result set
    /// size.
    pub limit: u16,
}

/// One ranked search hit.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SearchHit {
    /// The [`SearchKind`] indicating whether this hit refers to a task or an
    /// event.
    pub kind: SearchKind,
    /// The [`TaskId`] that owns this hit, used to navigate back to the task
    /// feed.
    pub task_id: TaskId,
    /// The matching event's global [`Seq`] for an event hit, or `None` for a
    /// task-title hit.
    pub seq: Option<Seq>,
    /// The hit title — the task title for a task hit, or the card title for an
    /// event hit.
    pub title: String,
    /// The BM25-ranked match snippet highlighting the query terms, when one is
    /// available from the FTS5 engine.
    pub snippet: Option<String>,
    /// The FTS5 `bm25` relevance score; lower values indicate a better match.
    pub score: f64,
}

/// A page of ranked search hits.
///
/// `has_more` is computed by fetch-N+1 (request `limit + 1`, return `limit`),
/// never an exact total.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SearchHits {
    /// The ranked hits for this page, capped at the requested limit per
    /// [`SearchQuery::limit`].
    pub hits: Vec<SearchHit>,
    /// Indicates whether at least one more hit exists beyond this page, computed
    /// by the fetch-N+1 strategy.
    pub has_more: bool,
}

/// A summary of one hot-to-cold archival sweep.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArchiveReport {
    /// The number of tasks moved from hot storage to cold storage during this
    /// sweep.
    pub tasks_archived: u64,
    /// The number of event rows relocated from the hot store to cold storage.
    pub events_moved: u64,
    /// The number of body rows pruned from the hot store after their events were
    /// moved.
    pub bodies_pruned: u64,
    /// The number of bytes reclaimed from the hot store, available for reuse
    /// after the sweep completes.
    pub bytes_reclaimed: u64,
}

#[cfg(test)]
mod tests {
    use super::{
        ArchiveReport, Archiver, BoxedSession, CancelToken, EventStore, FacetCount, FacetCounts,
        FeedFilter, PrefStore, ProviderTransport, RoleRunner, RunOutcome, SearchHit, SearchHits,
        SearchKind, SearchQuery, Session, Store, WriteCmd,
    };
    use crate::error::CoreError;
    use crate::event::{Card, CardStatus, Event, EventKind, Seq};
    use crate::provider::Provider;
    use crate::role::{EnvVar, ProviderSpec, RoleId};
    use crate::session::StreamId;
    use crate::task::TaskId;
    use crate::test_support::{assert_encodes_as_msgpack_bin8, assert_msgpack_round_trip};
    use crate::workflow::{StateId, WorkflowId};
    use async_trait::async_trait;
    use std::collections::HashSet;
    use std::time::Duration;

    /// Builds the smallest valid [`Card`] for seeding a [`WriteCmd`]: a `Comment`
    /// with an empty body.
    fn sample_card() -> Card {
        Card {
            kind: EventKind::Comment,
            title: "hello".to_owned(),
            summary: None,
            tool: None,
            status: CardStatus::Completed,
            raw: Vec::new(),
        }
    }

    /// Builds a representative `kiro-cli` [`ProviderSpec`] — no args, one env
    /// override — enough to drive [`MockTransport::launch`].
    fn sample_spec() -> ProviderSpec {
        ProviderSpec {
            provider: Provider::KiroCli,
            command: "kiro-cli".to_owned(),
            args: Vec::new(),
            env: vec![EnvVar {
                key: "K".to_owned(),
                value: "V".to_owned(),
            }],
        }
    }

    /// Builds the smallest valid [`WriteCmd`] the writer seam accepts: stream 0,
    /// no body.
    fn write_cmd() -> WriteCmd {
        WriteCmd {
            task: TaskId(1),
            stream_id: StreamId(0),
            parent_stream: None,
            stream_seq: 0,
            ts_micros: 0,
            card: sample_card(),
            body: None,
        }
    }

    /// Builds a minimal all-kinds [`SearchQuery`]: a one-character term, no kind
    /// constraint, a small limit.
    fn search_query() -> SearchQuery {
        SearchQuery {
            text: "x".to_owned(),
            kinds: Vec::new(),
            limit: 5,
        }
    }

    /// A deterministic in-memory [`Session`] test double returning a fixed id.
    struct MockSession {
        id: String,
    }

    impl Session for MockSession {
        fn session_id(&self) -> &str {
            &self.id
        }

        fn provider(&self) -> Provider {
            Provider::ClaudeCode
        }
    }

    /// A [`ProviderTransport`] test double that launches a [`MockSession`].
    struct MockTransport;

    impl ProviderTransport for MockTransport {
        fn launch(&self, _spec: &ProviderSpec) -> Result<BoxedSession, CoreError> {
            Ok(Box::new(MockSession {
                id: "sess-1".to_owned(),
            }))
        }
    }

    /// A [`RoleRunner`] test double returning a fixed `done` outcome.
    struct MockRunner;

    #[async_trait]
    impl RoleRunner for MockRunner {
        async fn run_role(
            &self,
            _task: TaskId,
            _role: RoleId,
            _brief: String,
            _ct: CancelToken,
        ) -> Result<RunOutcome, CoreError> {
            Ok(RunOutcome {
                summary: "ok".to_owned(),
                outcome: "done".to_owned(),
            })
        }
    }

    /// A [`Store`] test double returning fixed values for every seam method, so a
    /// seam call can be exercised through `dyn` without real I/O.
    struct MockStore;

    #[async_trait]
    impl EventStore for MockStore {
        async fn commit(&self, _cmd: WriteCmd) -> Result<Seq, CoreError> {
            Ok(Seq(1))
        }

        async fn feed_page(
            &self,
            _task: TaskId,
            _before: Option<Seq>,
            _limit: u16,
        ) -> Result<Vec<Event>, CoreError> {
            Ok(Vec::new())
        }

        async fn facet_counts(&self, _filter: &FeedFilter) -> Result<FacetCounts, CoreError> {
            Ok(FacetCounts {
                workflows: Vec::new(),
                states: Vec::new(),
                tags: Vec::new(),
            })
        }

        async fn search(&self, _query: &SearchQuery) -> Result<SearchHits, CoreError> {
            Ok(SearchHits {
                hits: Vec::new(),
                has_more: false,
            })
        }

        async fn backfill_since(
            &self,
            _after_seq: Seq,
            _limit: u32,
        ) -> Result<Vec<Event>, CoreError> {
            Ok(Vec::new())
        }
    }

    #[async_trait]
    impl PrefStore for MockStore {
        async fn get_pref(&self, _key: &str) -> Result<Option<String>, CoreError> {
            Ok(Some("primer-dark".to_owned()))
        }

        async fn put_pref(&self, _key: &str, _val: &str) -> Result<(), CoreError> {
            Ok(())
        }
    }

    #[async_trait]
    impl Archiver for MockStore {
        async fn archive_idle(
            &self,
            _older_than: Duration,
            _ct: CancelToken,
        ) -> Result<ArchiveReport, CoreError> {
            Ok(ArchiveReport::default())
        }
    }

    #[test]
    fn provider_transport_seam_launches_a_boxed_session() {
        let transport = MockTransport;

        let session = transport
            .launch(&sample_spec())
            .expect("mock transport launches a session");

        assert_eq!(session.session_id(), "sess-1");
        assert_eq!(session.provider(), Provider::ClaudeCode);
    }

    #[tokio::test]
    async fn role_runner_seam_returns_an_outcome() {
        let runner: Box<dyn RoleRunner> = Box::new(MockRunner);

        let outcome = runner
            .run_role(
                TaskId(1),
                RoleId::from("dev"),
                "brief".to_owned(),
                CancelToken::new(),
            )
            .await
            .expect("mock role run returns an outcome");

        assert_eq!(outcome.outcome, "done");
    }

    #[tokio::test]
    async fn event_store_seam_commits_a_write_command() {
        let store: Box<dyn EventStore> = Box::new(MockStore);

        let seq = store
            .commit(write_cmd())
            .await
            .expect("mock commit returns a seq");

        assert_eq!(seq, Seq(1));
    }

    #[tokio::test]
    async fn event_store_seam_reads_an_empty_feed_page() {
        let store: Box<dyn EventStore> = Box::new(MockStore);

        let page = store
            .feed_page(TaskId(1), None, 10)
            .await
            .expect("mock feed page reads empty");

        assert!(page.is_empty());
    }

    #[tokio::test]
    async fn event_store_seam_computes_facet_counts() {
        let store: Box<dyn EventStore> = Box::new(MockStore);

        let counts = store
            .facet_counts(&FeedFilter::default())
            .await
            .expect("mock facet counts");

        assert!(counts.workflows.is_empty());
    }

    #[tokio::test]
    async fn event_store_seam_runs_a_search() {
        let store: Box<dyn EventStore> = Box::new(MockStore);

        let hits = store
            .search(&search_query())
            .await
            .expect("mock search runs");

        assert!(hits.hits.is_empty());
    }

    #[tokio::test]
    async fn event_store_seam_backfills_since_a_cursor() {
        let store: Box<dyn EventStore> = Box::new(MockStore);

        let events = store
            .backfill_since(Seq(0), 100)
            .await
            .expect("mock backfill returns empty");

        assert!(events.is_empty());
    }

    #[tokio::test]
    async fn pref_store_seam_reads_a_stored_pref() {
        let store: Box<dyn PrefStore> = Box::new(MockStore);

        let pref = store.get_pref("theme").await.expect("mock pref read");

        assert_eq!(pref, Some("primer-dark".to_owned()));
    }

    #[tokio::test]
    async fn pref_store_seam_writes_a_pref() {
        let store: Box<dyn PrefStore> = Box::new(MockStore);

        let written = store.put_pref("theme", "primer-dark").await;

        assert!(written.is_ok());
    }

    #[tokio::test]
    async fn archiver_seam_runs_a_sweep() {
        let store: Box<dyn Archiver> = Box::new(MockStore);

        let report = store
            .archive_idle(Duration::from_secs(45), CancelToken::new())
            .await
            .expect("mock sweep returns a report");

        assert_eq!(report, ArchiveReport::default());
    }

    #[tokio::test]
    async fn store_composite_dispatches_a_focused_method_through_dyn() {
        let store: Box<dyn Store> = Box::new(MockStore);

        let seq = store
            .commit(write_cmd())
            .await
            .expect("composite commit returns a seq");

        assert_eq!(seq, Seq(1));
    }

    #[test]
    fn run_outcome_round_trips_clones_and_debugs() {
        let outcome = RunOutcome {
            summary: "ok".to_owned(),
            outcome: "done".to_owned(),
        };

        assert_msgpack_round_trip(&outcome);
        assert_eq!(outcome.clone(), outcome);
        assert!(format!("{outcome:?}").contains("done"));
    }

    #[test]
    fn write_cmd_round_trips_with_and_without_a_body() {
        let with_body = WriteCmd {
            task: TaskId(1),
            stream_id: StreamId(2),
            parent_stream: Some(StreamId(0)),
            stream_seq: 5,
            ts_micros: 1_700_000_000,
            card: sample_card(),
            body: Some(vec![9, 8, 7]),
        };
        let without_body = WriteCmd {
            body: None,
            ..with_body.clone()
        };

        assert_msgpack_round_trip(&with_body);
        assert_msgpack_round_trip(&without_body);
    }

    #[test]
    fn write_cmd_body_encodes_as_compact_msgpack_bin_not_array_of_int() {
        let body = vec![0xff_u8; 64];
        let cmd = WriteCmd {
            task: TaskId(1),
            stream_id: StreamId(0),
            parent_stream: None,
            stream_seq: 0,
            ts_micros: 0,
            card: sample_card(),
            body: Some(body.clone()),
        };

        let encoded = rmp_serde::to_vec_named(&cmd).expect("encode write cmd");

        assert_encodes_as_msgpack_bin8(&encoded, &body).expect("body encodes as a bin8 frame");
    }

    #[test]
    fn feed_filter_defaults_to_no_constraints() {
        let filter = FeedFilter::default();

        assert_eq!(
            filter,
            FeedFilter {
                workflow: None,
                state: None,
                tags: Vec::new(),
                autopilot: None,
            }
        );
    }

    #[test]
    fn feed_filter_round_trips_clones_and_debugs() {
        let filter = FeedFilter {
            workflow: Some(WorkflowId::from("dev")),
            state: Some(StateId::from("design")),
            tags: vec!["api".to_owned()],
            autopilot: Some(true),
        };

        assert_msgpack_round_trip(&filter);
        assert_eq!(filter.clone(), filter);
        assert!(format!("{filter:?}").contains("dev"));
    }

    #[test]
    fn facet_counts_round_trips_clones_and_debugs() {
        let counts = FacetCounts {
            workflows: vec![FacetCount {
                value: "dev".to_owned(),
                count: 3,
            }],
            states: vec![FacetCount {
                value: "ship".to_owned(),
                count: 1,
            }],
            tags: Vec::new(),
        };

        assert_msgpack_round_trip(&counts);
        assert_eq!(counts.clone(), counts);
        assert!(format!("{counts:?}").contains("dev"));
    }

    #[test]
    fn every_search_kind_round_trips() {
        for kind in [SearchKind::Task, SearchKind::Event] {
            assert_msgpack_round_trip(&kind);
        }
    }

    #[test]
    fn search_kind_is_usable_as_a_set_key() {
        let mut kinds = HashSet::new();
        kinds.insert(SearchKind::Task);

        assert!(kinds.contains(&SearchKind::Task));
        assert!(!kinds.contains(&SearchKind::Event));
    }

    #[test]
    fn search_query_round_trips_clones_and_debugs() {
        let query = SearchQuery {
            text: "pagination".to_owned(),
            kinds: vec![SearchKind::Task, SearchKind::Event],
            limit: 20,
        };

        assert_msgpack_round_trip(&query);
        assert_eq!(query.clone(), query);
        assert!(format!("{query:?}").contains("pagination"));
    }

    #[test]
    fn search_hits_round_trip_clones_and_debug() {
        let hits = SearchHits {
            hits: vec![SearchHit {
                kind: SearchKind::Event,
                task_id: TaskId(7),
                seq: Some(Seq(42)),
                title: "edit".to_owned(),
                snippet: Some("…patch…".to_owned()),
                score: 0.95,
            }],
            has_more: true,
        };

        assert_msgpack_round_trip(&hits);
        assert_eq!(hits.clone(), hits);
        assert!(format!("{hits:?}").contains("edit"));
    }

    #[test]
    fn archive_report_defaults_to_zero_clones_and_round_trips() {
        let report = ArchiveReport::default();

        assert_msgpack_round_trip(&report);
        assert_eq!(report.clone(), report);
        assert_eq!(report.events_moved, 0);
    }
}
