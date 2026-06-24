//! Integration tests for `Normalizer::run()` and `drive_session()`.
//!
//! Exercises the full ACP session lifecycle via `Channel::duplex()` + a mock
//! agent, asserting:
//! - Each `SessionUpdate` variant normalizes to the right [`Card`].
//! - Durable-subset forwarding to the writer.
//! - Per-stream FIFO ordering under interleaved streams.
//! - The CANCEL path (ct cancelled → cancelled outcome).
//! - The GATE path (autopilot=false → gate card + decision honored).
//! - The RESUME/load path (`SessionMode::Resume` → `load_session`).
//! - The prompt-timeout branch.
//! - The backpressure-cancel branch.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use agent_client_protocol::schema::v1::{
    CancelNotification, ContentBlock, ContentChunk, InitializeRequest, InitializeResponse,
    LoadSessionRequest, LoadSessionResponse, NewSessionRequest, NewSessionResponse,
    PermissionOption, PermissionOptionKind, PromptRequest, PromptResponse,
    RequestPermissionRequest, ResumeSessionRequest, ResumeSessionResponse, SessionId,
    SessionNotification, SessionUpdate, StopReason, TextContent, ToolCall, ToolCallUpdate,
    ToolCallUpdateFields,
};
use agent_client_protocol::{
    Agent, Channel, Client, ConnectionTo, Error, on_receive_notification, on_receive_request,
};
use agentspaces_core::{CancelToken, EventKind, StreamId, TaskId, WriteCmd};
use normalizer::{
    AlwaysAllowGate, AutopilotGate, BusHandle, BusSink, LiveCard, Normalizer, PermissionGate,
    SessionMode, WriterHandle,
};
use tokio::sync::mpsc;

const TEST_TIMEOUT: Duration = Duration::from_secs(10);

// --- Test infrastructure ---

struct RecordingBus {
    cards: Arc<Mutex<Vec<LiveCard>>>,
}

impl BusSink for RecordingBus {
    fn emit(&self, card: LiveCard) {
        if let Ok(mut guard) = self.cards.lock() {
            guard.push(card);
        }
    }
}

fn recording_bus() -> (BusHandle, Arc<Mutex<Vec<LiveCard>>>) {
    let cards = Arc::new(Mutex::new(Vec::new()));
    let bus: BusHandle = Box::new(RecordingBus {
        cards: Arc::clone(&cards),
    });

    (bus, cards)
}

fn sample_text_update(text: &str) -> SessionUpdate {
    let chunk = ContentChunk::new(ContentBlock::Text(TextContent::new(text)));
    SessionUpdate::AgentMessageChunk(chunk)
}

fn sample_tool_call_update(id: &str, title: &str) -> SessionUpdate {
    SessionUpdate::ToolCall(ToolCall::new(id.to_owned(), title.to_owned()))
}

fn sample_tool_update(id: &str) -> SessionUpdate {
    SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(
        id.to_owned(),
        ToolCallUpdateFields::default(),
    ))
}

/// Runs the minimal mock agent that responds to prompts with scripted updates.
async fn run_mock_agent(
    transport: Channel,
    prompt_updates: Vec<SessionUpdate>,
    stop_reason: StopReason,
    request_permission: bool,
    cancelled: Arc<AtomicBool>,
) -> Result<(), Error> {
    let prompt_updates = Arc::new(prompt_updates);

    Agent
        .builder()
        .name("mock-agent")
        .on_receive_request(
            async move |request: InitializeRequest, responder, _cx| {
                responder.respond(InitializeResponse::new(request.protocol_version))
            },
            on_receive_request!(),
        )
        .on_receive_request(
            async move |_request: NewSessionRequest, responder, _cx| {
                responder.respond(NewSessionResponse::new(SessionId::new("test-session")))
            },
            on_receive_request!(),
        )
        .on_receive_request(
            async move |request: LoadSessionRequest, responder, cx: ConnectionTo<Client>| {
                // Re-stream a single update for load path verification.
                let notification = SessionNotification::new(
                    request.session_id.clone(),
                    sample_text_update("loaded"),
                );
                cx.send_notification(notification)?;
                responder.respond(LoadSessionResponse::new())
            },
            on_receive_request!(),
        )
        .on_receive_request(
            async move |_request: ResumeSessionRequest, responder, _cx| {
                responder.respond(ResumeSessionResponse::new())
            },
            on_receive_request!(),
        )
        .on_receive_request(
            {
                let updates = Arc::clone(&prompt_updates);
                async move |request: PromptRequest, responder, cx: ConnectionTo<Client>| {
                    let updates = updates.clone();
                    let do_permission = request_permission;
                    let connection = cx.clone();

                    cx.spawn(async move {
                        for update in updates.iter() {
                            let notification = SessionNotification::new(
                                request.session_id.clone(),
                                update.clone(),
                            );
                            connection.send_notification(notification)?;
                        }

                        if do_permission {
                            let tool_call = ToolCallUpdate::new(
                                "call-1".to_owned(),
                                ToolCallUpdateFields::default(),
                            );
                            let options = vec![PermissionOption::new(
                                "allow",
                                "Allow",
                                PermissionOptionKind::AllowOnce,
                            )];
                            let perm_request = RequestPermissionRequest::new(
                                request.session_id.clone(),
                                tool_call,
                                options,
                            );
                            let _response =
                                connection.send_request(perm_request).block_task().await?;
                        }

                        responder.respond(PromptResponse::new(stop_reason))
                    })?;

                    Ok(())
                }
            },
            on_receive_request!(),
        )
        .on_receive_notification(
            {
                let cancelled = cancelled.clone();
                async move |_notification: CancelNotification, _cx| {
                    cancelled.store(true, Ordering::SeqCst);
                    Ok(())
                }
            },
            on_receive_notification!(),
        )
        .connect_to(transport)
        .await
}

/// Configuration for a test-driven normalizer session.
struct TestSession {
    normalizer: Normalizer,
    agent_transport: Channel,
    client_transport: Channel,
    prompt_updates: Vec<SessionUpdate>,
    stop_reason: StopReason,
    request_permission: bool,
    mode: SessionMode,
    ct: CancelToken,
}

/// Drives the mock agent and normalizer concurrently with a hard timeout.
async fn drive_normalizer(
    session: TestSession,
) -> Result<agentspaces_core::RunOutcome, normalizer::NormalizerError> {
    let cancelled = Arc::new(AtomicBool::new(false));

    let agent = run_mock_agent(
        session.agent_transport,
        session.prompt_updates,
        session.stop_reason,
        session.request_permission,
        cancelled,
    );

    let client = session.normalizer.run(
        session.client_transport,
        "do the thing".to_owned(),
        std::path::PathBuf::from("/workspace"),
        session.mode,
        session.ct,
    );

    let raced = async {
        tokio::select! {
            biased;
            client_result = client => client_result,
            agent_result = agent => {
                Err(normalizer::NormalizerError::Acp(format!("mock agent ended early: {agent_result:?}")))
            }
        }
    };

    match tokio::time::timeout(TEST_TIMEOUT, raced).await {
        Ok(result) => result,
        Err(_) => Err(normalizer::NormalizerError::Acp(
            "test timed out".to_owned(),
        )),
    }
}

fn build_normalizer(
    bus: BusHandle,
    writer: WriterHandle,
    gate: Arc<dyn PermissionGate>,
    autopilot: Arc<AtomicBool>,
) -> Normalizer {
    Normalizer {
        task: TaskId(1),
        role: agentspaces_core::RoleId("test-role".to_owned()),
        gate,
        autopilot,
        bus,
        writer,
        max_turn: Duration::from_secs(5),
    }
}

// --- Tests ---

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn happy_path_normalizes_updates_and_completes() {
    let (bus, bus_cards) = recording_bus();
    let (writer_tx, mut writer_rx): (WriterHandle, mpsc::Receiver<WriteCmd>) = mpsc::channel(64);
    let autopilot = Arc::new(AtomicBool::new(true));
    let gate: Arc<dyn PermissionGate> = Arc::new(AlwaysAllowGate);
    let normalizer = build_normalizer(bus, writer_tx, gate, autopilot);

    let updates = vec![
        sample_text_update("hello"),
        sample_tool_call_update("tc-1", "read_file"),
    ];
    let (client_ch, agent_ch) = Channel::duplex();
    let ct = CancelToken::new();

    let outcome = drive_normalizer(TestSession {
        normalizer,
        agent_transport: agent_ch,
        client_transport: client_ch,
        prompt_updates: updates,
        stop_reason: StopReason::EndTurn,
        request_permission: false,
        mode: SessionMode::New,
        ct,
    })
    .await
    .expect("normalizer completes");

    assert_eq!(outcome.outcome, "done");

    let cards = bus_cards.lock().unwrap();
    assert!(cards.len() >= 2);
    assert_eq!(cards[0].card.kind, EventKind::AgentText);
    assert_eq!(cards[1].card.kind, EventKind::ToolCall);

    // Only durable events go to the writer (ToolCall is durable, AgentText is not).
    let mut durable_cmds = Vec::new();
    while let Ok(cmd) = writer_rx.try_recv() {
        durable_cmds.push(cmd);
    }
    assert!(!durable_cmds.is_empty());
    assert!(
        durable_cmds
            .iter()
            .all(|c| c.card.kind == EventKind::ToolCall)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durable_subset_excludes_ephemeral_text() {
    let (bus, _bus_cards) = recording_bus();
    let (writer_tx, mut writer_rx): (WriterHandle, mpsc::Receiver<WriteCmd>) = mpsc::channel(64);
    let autopilot = Arc::new(AtomicBool::new(true));
    let gate: Arc<dyn PermissionGate> = Arc::new(AlwaysAllowGate);
    let normalizer = build_normalizer(bus, writer_tx, gate, autopilot);

    let updates = vec![
        sample_text_update("ephemeral-1"),
        sample_text_update("ephemeral-2"),
        sample_tool_call_update("tc-1", "write_file"),
        sample_text_update("ephemeral-3"),
    ];
    let (client_ch, agent_ch) = Channel::duplex();
    let ct = CancelToken::new();

    drive_normalizer(TestSession {
        normalizer,
        agent_transport: agent_ch,
        client_transport: client_ch,
        prompt_updates: updates,
        stop_reason: StopReason::EndTurn,
        request_permission: false,
        mode: SessionMode::New,
        ct,
    })
    .await
    .expect("normalizer completes");

    let mut durable_cmds = Vec::new();
    while let Ok(cmd) = writer_rx.try_recv() {
        durable_cmds.push(cmd);
    }

    // Only the ToolCall is durable; 3 text chunks are ephemeral.
    assert_eq!(durable_cmds.len(), 1);
    assert_eq!(durable_cmds[0].card.kind, EventKind::ToolCall);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn per_stream_fifo_under_interleaved_tool_calls() {
    let (bus, _bus_cards) = recording_bus();
    let (writer_tx, mut writer_rx): (WriterHandle, mpsc::Receiver<WriteCmd>) = mpsc::channel(64);
    let autopilot = Arc::new(AtomicBool::new(true));
    let gate: Arc<dyn PermissionGate> = Arc::new(AlwaysAllowGate);
    let normalizer = build_normalizer(bus, writer_tx, gate, autopilot);

    let updates = vec![
        sample_tool_call_update("tc-a", "tool_a"),
        sample_tool_call_update("tc-b", "tool_b"),
        sample_tool_update("tc-a"),
        sample_tool_update("tc-b"),
    ];
    let (client_ch, agent_ch) = Channel::duplex();
    let ct = CancelToken::new();

    drive_normalizer(TestSession {
        normalizer,
        agent_transport: agent_ch,
        client_transport: client_ch,
        prompt_updates: updates,
        stop_reason: StopReason::EndTurn,
        request_permission: false,
        mode: SessionMode::New,
        ct,
    })
    .await
    .expect("normalizer completes");

    let mut cmds = Vec::new();
    while let Ok(cmd) = writer_rx.try_recv() {
        cmds.push(cmd);
    }

    // Verify per-stream contiguity.
    let stream_a: Vec<u64> = cmds
        .iter()
        .filter(|c| c.stream_id == StreamId(1))
        .map(|c| c.stream_seq)
        .collect();
    let stream_b: Vec<u64> = cmds
        .iter()
        .filter(|c| c.stream_id == StreamId(2))
        .map(|c| c.stream_seq)
        .collect();

    assert_eq!(stream_a, vec![0, 1]);
    assert_eq!(stream_b, vec![0, 1]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancel_path_produces_cancelled_outcome() {
    let (bus, _bus_cards) = recording_bus();
    let (writer_tx, _writer_rx): (WriterHandle, mpsc::Receiver<WriteCmd>) = mpsc::channel(64);
    let autopilot = Arc::new(AtomicBool::new(true));
    let gate: Arc<dyn PermissionGate> = Arc::new(AlwaysAllowGate);
    let normalizer = build_normalizer(bus, writer_tx, gate, autopilot);

    let (client_ch, agent_ch) = Channel::duplex();
    let ct = CancelToken::new();

    // Cancel after a short delay.
    let ct_clone = ct.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(20)).await;
        ct_clone.cancel();
    });

    // Use a slow agent that delays the prompt response so cancellation fires first.
    let agent = Agent
        .builder()
        .name("slow-cancel-agent")
        .on_receive_request(
            async move |request: InitializeRequest, responder, _cx| {
                responder.respond(InitializeResponse::new(request.protocol_version))
            },
            on_receive_request!(),
        )
        .on_receive_request(
            async move |_request: NewSessionRequest, responder, _cx| {
                responder.respond(NewSessionResponse::new(SessionId::new("cancel-session")))
            },
            on_receive_request!(),
        )
        .on_receive_request(
            async move |_request: PromptRequest, responder, _cx| {
                tokio::time::sleep(Duration::from_secs(5)).await;
                responder.respond(PromptResponse::new(StopReason::EndTurn))
            },
            on_receive_request!(),
        )
        .on_receive_notification(
            async move |_notification: CancelNotification, _cx| Ok(()),
            on_receive_notification!(),
        )
        .connect_to(agent_ch);

    let client = normalizer.run(
        client_ch,
        "do the thing".to_owned(),
        std::path::PathBuf::from("/workspace"),
        SessionMode::New,
        ct,
    );

    let raced = async {
        tokio::select! {
            biased;
            client_result = client => client_result,
            agent_result = agent => {
                Err(normalizer::NormalizerError::Acp(format!("agent ended: {agent_result:?}")))
            }
        }
    };

    let outcome = tokio::time::timeout(TEST_TIMEOUT, raced)
        .await
        .expect("test completes")
        .expect("normalizer returns outcome");

    assert_eq!(outcome.outcome, "cancelled");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gate_path_autopilot_false_allow_decision_proceeds() {
    let (bus, bus_cards) = recording_bus();
    let (writer_tx, _writer_rx): (WriterHandle, mpsc::Receiver<WriteCmd>) = mpsc::channel(64);
    let autopilot = Arc::new(AtomicBool::new(false));
    // AlwaysAllowGate.decide_sync returns Allow even when autopilot=false.
    // This means the permission closure returns Allow directly — no gate card.
    let gate: Arc<dyn PermissionGate> = Arc::new(AlwaysAllowGate);
    let normalizer = build_normalizer(bus, writer_tx, gate, autopilot);

    let updates = vec![sample_text_update("before gate")];
    let (client_ch, agent_ch) = Channel::duplex();
    let ct = CancelToken::new();

    let outcome = drive_normalizer(TestSession {
        normalizer,
        agent_transport: agent_ch,
        client_transport: client_ch,
        prompt_updates: updates,
        stop_reason: StopReason::EndTurn,
        request_permission: true,
        mode: SessionMode::New,
        ct,
    })
    .await
    .expect("normalizer completes with gate allow");

    // The tool proceeds because AlwaysAllowGate allows.
    assert_eq!(outcome.outcome, "done");

    // No gate card emitted because the gate allowed (no operator intervention needed).
    let cards = bus_cards.lock().unwrap();
    let gate_cards: Vec<_> = cards
        .iter()
        .filter(|c| c.card.kind == EventKind::Gate)
        .collect();
    assert!(gate_cards.is_empty(), "no gate card when gate allows");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gate_path_autopilot_false_cancelled_decision_rejects() {
    let (bus, bus_cards) = recording_bus();
    let (writer_tx, _writer_rx): (WriterHandle, mpsc::Receiver<WriteCmd>) = mpsc::channel(64);
    let autopilot = Arc::new(AtomicBool::new(false));
    // AutopilotGate with autopilot=false returns GateDecision::Cancelled.
    let gate: Arc<dyn PermissionGate> = Arc::new(AutopilotGate::new(Arc::clone(&autopilot)));
    let normalizer = build_normalizer(bus, writer_tx, gate, autopilot);

    let updates = vec![sample_text_update("before gate")];
    let (client_ch, agent_ch) = Channel::duplex();
    let ct = CancelToken::new();

    let outcome = drive_normalizer(TestSession {
        normalizer,
        agent_transport: agent_ch,
        client_transport: client_ch,
        prompt_updates: updates,
        stop_reason: StopReason::EndTurn,
        request_permission: true,
        mode: SessionMode::New,
        ct,
    })
    .await
    .expect("normalizer completes with gate cancel");

    // The normalizer still completes — the permission is rejected but the
    // session continues (the provider handles the cancellation outcome).
    assert_eq!(outcome.outcome, "done");

    // Verify a gate card was emitted.
    let cards = bus_cards.lock().unwrap();
    let gate_cards: Vec<_> = cards
        .iter()
        .filter(|c| c.card.kind == EventKind::Gate)
        .collect();
    assert!(
        !gate_cards.is_empty(),
        "gate card emitted even on cancel decision"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn resume_mode_calls_load_session() {
    let (bus, bus_cards) = recording_bus();
    let (writer_tx, _writer_rx): (WriterHandle, mpsc::Receiver<WriteCmd>) = mpsc::channel(64);
    let autopilot = Arc::new(AtomicBool::new(true));
    let gate: Arc<dyn PermissionGate> = Arc::new(AlwaysAllowGate);
    let normalizer = build_normalizer(bus, writer_tx, gate, autopilot);

    let (client_ch, agent_ch) = Channel::duplex();
    let ct = CancelToken::new();
    let mode = SessionMode::Resume {
        session_id: SessionId::new("prior-session"),
    };

    let outcome = drive_normalizer(TestSession {
        normalizer,
        agent_transport: agent_ch,
        client_transport: client_ch,
        prompt_updates: Vec::new(),
        stop_reason: StopReason::EndTurn,
        request_permission: false,
        mode,
        ct,
    })
    .await
    .expect("normalizer completes on resume");

    assert_eq!(outcome.outcome, "done");

    // The mock agent sends one "loaded" update on load_session.
    let cards = bus_cards.lock().unwrap();
    let loaded: Vec<_> = cards.iter().filter(|c| c.card.title == "loaded").collect();
    assert!(!loaded.is_empty(), "load_session replayed the transcript");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn prompt_timeout_produces_timeout_outcome() {
    let (bus, _bus_cards) = recording_bus();
    let (writer_tx, _writer_rx): (WriterHandle, mpsc::Receiver<WriteCmd>) = mpsc::channel(64);
    let autopilot = Arc::new(AtomicBool::new(true));
    let gate: Arc<dyn PermissionGate> = Arc::new(AlwaysAllowGate);

    // Set a very short max_turn so the mock agent's prompt handler (which
    // completes normally) might still trigger timeout. Instead, we use a mock
    // that never completes the prompt.
    let mut normalizer = build_normalizer(bus, writer_tx, gate, autopilot);
    normalizer.max_turn = Duration::from_millis(50);

    let (client_ch, agent_ch) = Channel::duplex();
    let ct = CancelToken::new();

    // Use a custom agent that delays the prompt response past the timeout.
    let agent = Agent
        .builder()
        .name("slow-agent")
        .on_receive_request(
            async move |request: InitializeRequest, responder, _cx| {
                responder.respond(InitializeResponse::new(request.protocol_version))
            },
            on_receive_request!(),
        )
        .on_receive_request(
            async move |_request: NewSessionRequest, responder, _cx| {
                responder.respond(NewSessionResponse::new(SessionId::new("slow-session")))
            },
            on_receive_request!(),
        )
        .on_receive_request(
            async move |_request: PromptRequest, responder, _cx| {
                // Delay longer than max_turn (50ms).
                tokio::time::sleep(Duration::from_secs(5)).await;
                responder.respond(PromptResponse::new(StopReason::EndTurn))
            },
            on_receive_request!(),
        )
        .on_receive_notification(
            async move |_notification: CancelNotification, _cx| Ok(()),
            on_receive_notification!(),
        )
        .connect_to(agent_ch);

    let client = normalizer.run(
        client_ch,
        "do the thing".to_owned(),
        std::path::PathBuf::from("/workspace"),
        SessionMode::New,
        ct,
    );

    let raced = async {
        tokio::select! {
            biased;
            client_result = client => client_result,
            agent_result = agent => {
                Err(normalizer::NormalizerError::Acp(format!("agent ended: {agent_result:?}")))
            }
        }
    };

    let outcome = tokio::time::timeout(TEST_TIMEOUT, raced)
        .await
        .expect("test completes")
        .expect("normalizer returns outcome");

    assert_eq!(outcome.outcome, "timeout");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn backpressure_cancel_does_not_hang() {
    let (bus, _bus_cards) = recording_bus();
    // Channel capacity = 1 to trigger backpressure quickly.
    let (writer_tx, _writer_rx): (WriterHandle, mpsc::Receiver<WriteCmd>) = mpsc::channel(1);
    let autopilot = Arc::new(AtomicBool::new(true));
    let gate: Arc<dyn PermissionGate> = Arc::new(AlwaysAllowGate);
    let mut normalizer = build_normalizer(bus, writer_tx, gate, autopilot);
    normalizer.max_turn = Duration::from_secs(10);

    let (client_ch, agent_ch) = Channel::duplex();
    let ct = CancelToken::new();

    // Cancel after a short delay to trigger cancellation during backpressure.
    let ct_clone = ct.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(20)).await;
        ct_clone.cancel();
    });

    // Use a slow agent that sends many durable events then delays the response.
    let agent = Agent
        .builder()
        .name("backpressure-agent")
        .on_receive_request(
            async move |request: InitializeRequest, responder, _cx| {
                responder.respond(InitializeResponse::new(request.protocol_version))
            },
            on_receive_request!(),
        )
        .on_receive_request(
            async move |_request: NewSessionRequest, responder, _cx| {
                responder.respond(NewSessionResponse::new(SessionId::new("bp-session")))
            },
            on_receive_request!(),
        )
        .on_receive_request(
            async move |request: PromptRequest, responder, cx: ConnectionTo<Client>| {
                // Send many durable events quickly to fill the bounded writer channel.
                for i in 0..10 {
                    let update = SessionUpdate::ToolCall(ToolCall::new(
                        format!("tc-{i}"),
                        format!("tool-{i}"),
                    ));
                    let notification = SessionNotification::new(request.session_id.clone(), update);
                    cx.send_notification(notification)?;
                }

                // Delay the prompt response so cancel has time to fire.
                tokio::time::sleep(Duration::from_secs(5)).await;
                responder.respond(PromptResponse::new(StopReason::EndTurn))
            },
            on_receive_request!(),
        )
        .on_receive_notification(
            async move |_notification: CancelNotification, _cx| Ok(()),
            on_receive_notification!(),
        )
        .connect_to(agent_ch);

    let client = normalizer.run(
        client_ch,
        "do the thing".to_owned(),
        std::path::PathBuf::from("/workspace"),
        SessionMode::New,
        ct,
    );

    let raced = async {
        tokio::select! {
            biased;
            client_result = client => client_result,
            agent_result = agent => {
                Err(normalizer::NormalizerError::Acp(format!("agent ended: {agent_result:?}")))
            }
        }
    };

    let outcome = tokio::time::timeout(TEST_TIMEOUT, raced)
        .await
        .expect("test completes")
        .expect("normalizer returns outcome");

    // Should be cancelled, not hung from backpressure.
    assert_eq!(outcome.outcome, "cancelled");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn prompt_error_propagates_as_normalizer_error() {
    let (bus, _bus_cards) = recording_bus();
    let (writer_tx, _writer_rx): (WriterHandle, mpsc::Receiver<WriteCmd>) = mpsc::channel(64);
    let autopilot = Arc::new(AtomicBool::new(true));
    let gate: Arc<dyn PermissionGate> = Arc::new(AlwaysAllowGate);
    let normalizer = build_normalizer(bus, writer_tx, gate, autopilot);

    let (client_ch, agent_ch) = Channel::duplex();
    let ct = CancelToken::new();

    let agent = Agent
        .builder()
        .name("error-agent")
        .on_receive_request(
            async move |request: InitializeRequest, responder, _cx| {
                responder.respond(InitializeResponse::new(request.protocol_version))
            },
            on_receive_request!(),
        )
        .on_receive_request(
            async move |_request: NewSessionRequest, responder, _cx| {
                responder.respond(NewSessionResponse::new(SessionId::new("err-session")))
            },
            on_receive_request!(),
        )
        .on_receive_request(
            async move |_request: PromptRequest, responder, _cx| {
                responder.respond_with_error(Error::internal_error().data("boom"))
            },
            on_receive_request!(),
        )
        .on_receive_notification(
            async move |_notification: CancelNotification, _cx| Ok(()),
            on_receive_notification!(),
        )
        .connect_to(agent_ch);

    let client = normalizer.run(
        client_ch,
        "do the thing".to_owned(),
        std::path::PathBuf::from("/workspace"),
        SessionMode::New,
        ct,
    );

    let raced = async {
        tokio::select! {
            biased;
            client_result = client => client_result,
            agent_result = agent => {
                Err(normalizer::NormalizerError::Acp(format!("agent ended: {agent_result:?}")))
            }
        }
    };

    let result = tokio::time::timeout(TEST_TIMEOUT, raced)
        .await
        .expect("test completes");

    assert!(
        result.is_err(),
        "prompt error propagates as NormalizerError"
    );
}
