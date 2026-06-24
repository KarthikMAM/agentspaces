//! A deterministic, offline ACP test double.
//!
//! An in-process [`agent_client_protocol::Agent`] replays scripted
//! `session/update` transcripts (loaded from `tests/fixtures/`) over an in-memory
//! [`agent_client_protocol::Channel`], so the client crate — and downstream crates
//! that depend on it — can be exercised end-to-end without launching a live
//! provider subprocess. Each test drives the real [`acp::connect_client`] against
//! this double and asserts the surfaced stream, lifecycle, and permission behavior.

use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use acp::{
    AcpError, ClientConfig, PermissionDecision, cancel, connect_client, initialize, load_session,
    new_session, prompt, resume_session,
};
use agent_client_protocol::schema::v1::{
    CancelNotification, ContentBlock, ContentChunk, InitializeRequest, InitializeResponse,
    LoadSessionRequest, LoadSessionResponse, NewSessionRequest, NewSessionResponse,
    PermissionOption, PermissionOptionKind, PromptRequest, PromptResponse,
    RequestPermissionOutcome, RequestPermissionRequest, ResumeSessionRequest,
    ResumeSessionResponse, SessionId, SessionNotification, SessionUpdate, StopReason, TextContent,
    ToolCallUpdate, ToolCallUpdateFields,
};
use agent_client_protocol::util::internal_error;
use agent_client_protocol::{
    Agent, Channel, Client, ConnectionTo, Error, on_receive_notification, on_receive_request,
};
use serde::Deserialize;
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};

/// A scripted session transcript loaded from a fixture file.
#[derive(Clone, Deserialize)]
struct Transcript {
    updates: Vec<SessionUpdate>,
    stop_reason: StopReason,
}

/// The behavior the mock agent replays, shared across its message handlers.
#[derive(Clone)]
struct MockScript {
    prompt_updates: Arc<Vec<SessionUpdate>>,
    prompt_stop: StopReason,
    load_updates: Arc<Vec<SessionUpdate>>,
    request_permission: bool,
    permission_selected: Arc<Mutex<Option<bool>>>,
    cancelled: Arc<AtomicBool>,
}

const SESSION_ID: &str = "mock-session";
const TEST_TIMEOUT: Duration = Duration::from_secs(10);

/// Loads and parses a fixture transcript by name from `tests/fixtures/`.
fn load_transcript(name: &str) -> Result<Transcript, String> {
    let path = format!("tests/fixtures/{name}.json");
    let raw = std::fs::read_to_string(&path).map_err(|error| error.to_string())?;

    serde_json::from_str(&raw).map_err(|error| error.to_string())
}

/// Builds a mock script with no updates, no permission round-trip, and fresh slots.
fn empty_script() -> MockScript {
    MockScript {
        prompt_updates: Arc::new(Vec::new()),
        prompt_stop: StopReason::EndTurn,
        load_updates: Arc::new(Vec::new()),
        request_permission: false,
        permission_selected: Arc::new(Mutex::new(None)),
        cancelled: Arc::new(AtomicBool::new(false)),
    }
}

/// Builds one scripted agent-message update, so a transcript is non-empty by construction.
fn sample_update() -> SessionUpdate {
    let chunk = ContentChunk::new(ContentBlock::Text(TextContent::new("replayed turn output")));

    SessionUpdate::AgentMessageChunk(chunk)
}

/// Runs the in-process mock agent until the client closes the connection.
async fn run_mock_agent(transport: Channel, script: MockScript) -> Result<(), Error> {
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
                responder.respond(NewSessionResponse::new(SessionId::new(SESSION_ID)))
            },
            on_receive_request!(),
        )
        .on_receive_request(
            {
                let script = script.clone();
                async move |request: LoadSessionRequest, responder, cx: ConnectionTo<Client>| {
                    send_updates(&cx, &request.session_id, script.load_updates.as_slice())?;
                    responder.respond(LoadSessionResponse::new())
                }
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
                let script = script.clone();
                async move |request: PromptRequest, responder, cx: ConnectionTo<Client>| {
                    let script = script.clone();
                    let connection = cx.clone();

                    cx.spawn(async move {
                        send_updates(
                            &connection,
                            &request.session_id,
                            script.prompt_updates.as_slice(),
                        )?;

                        if script.request_permission {
                            let outcome =
                                request_permission(&connection, &request.session_id).await?;
                            record_permission(&script, &outcome);
                        }

                        responder.respond(PromptResponse::new(script.prompt_stop))
                    })?;

                    Ok(())
                }
            },
            on_receive_request!(),
        )
        .on_receive_notification(
            {
                let cancelled = script.cancelled.clone();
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

/// Sends each scripted update to the client as a `session/update` notification.
fn send_updates(
    connection: &ConnectionTo<Client>,
    session_id: &SessionId,
    updates: &[SessionUpdate],
) -> Result<(), Error> {
    for update in updates {
        let notification = SessionNotification::new(session_id.clone(), update.clone());
        connection.send_notification(notification)?;
    }

    Ok(())
}

/// Sends one permission request to the client and returns the chosen outcome.
async fn request_permission(
    connection: &ConnectionTo<Client>,
    session_id: &SessionId,
) -> Result<RequestPermissionOutcome, Error> {
    let tool_call = ToolCallUpdate::new("call-1", ToolCallUpdateFields::default());
    let options = vec![PermissionOption::new(
        "allow",
        "Allow",
        PermissionOptionKind::AllowOnce,
    )];
    let request = RequestPermissionRequest::new(session_id.clone(), tool_call, options);

    let response = connection.send_request(request).block_task().await?;

    Ok(response.outcome)
}

/// Records whether the client selected an option for the permission request.
fn record_permission(script: &MockScript, outcome: &RequestPermissionOutcome) {
    let selected = matches!(outcome, RequestPermissionOutcome::Selected(_));

    if let Ok(mut slot) = script.permission_selected.lock() {
        *slot = Some(selected);
    }
}

/// Drives the mock agent and client concurrently, bounded by a hard timeout.
///
/// Returns the client's result; the agent must outlive the client, so an agent
/// that finishes first (or a timeout) yields an error.
async fn drive<R>(
    agent: impl Future<Output = Result<(), Error>>,
    client: impl Future<Output = Result<R, AcpError>>,
) -> Result<R, AcpError> {
    let raced = async {
        tokio::select! {
            biased;
            client_result = client => client_result,
            agent_result = agent => {
                Err(AcpError::Protocol(format!("mock agent ended before client: {agent_result:?}")))
            }
        }
    };

    match tokio::time::timeout(TEST_TIMEOUT, raced).await {
        Ok(result) => result,
        Err(_) => Err(AcpError::Protocol("test timed out".to_owned())),
    }
}

/// Collects every notification currently queued in the update sink.
fn drain(receiver: &mut UnboundedReceiver<SessionNotification>) -> Vec<SessionNotification> {
    let mut collected = Vec::new();

    while let Ok(notification) = receiver.try_recv() {
        collected.push(notification);
    }

    collected
}

#[tokio::test]
async fn prompt_turn_surfaces_updates_and_stop_reason() {
    let transcript = load_transcript("prompt_turn").expect("load prompt_turn fixture");
    let expected_updates = transcript.updates.len();
    let permission_selected = Arc::new(Mutex::new(None));
    let script = MockScript {
        prompt_updates: Arc::new(transcript.updates.clone()),
        prompt_stop: transcript.stop_reason,
        request_permission: true,
        permission_selected: permission_selected.clone(),
        ..empty_script()
    };
    let (client_channel, agent_channel) = Channel::duplex();
    let (updates_tx, mut updates_rx) = unbounded_channel();
    let config = ClientConfig {
        updates: updates_tx,
        permission: Box::new(|_request| PermissionDecision::Allow),
        name: Some("test-client".to_owned()),
    };

    let client = connect_client(client_channel, config, async |cx| {
        initialize(&cx).await?;
        let session_id = new_session(&cx, "/workspace").await?;

        prompt(&cx, session_id, "do the thing").await
    });
    let stop_reason = drive(run_mock_agent(agent_channel, script), client)
        .await
        .expect("client connection succeeds");

    assert_eq!(stop_reason, StopReason::EndTurn);
    assert_eq!(drain(&mut updates_rx).len(), expected_updates);
    assert_eq!(
        *permission_selected.lock().expect("read permission slot"),
        Some(true)
    );
}

#[tokio::test]
async fn load_session_restreams_the_prior_transcript() {
    let load = load_transcript("load_transcript").expect("load load_transcript fixture");
    let expected_updates = load.updates.len();
    let script = MockScript {
        load_updates: Arc::new(load.updates),
        ..empty_script()
    };
    let (client_channel, agent_channel) = Channel::duplex();
    let (updates_tx, mut updates_rx) = unbounded_channel();
    let config = ClientConfig {
        updates: updates_tx,
        permission: Box::new(|_request| PermissionDecision::Reject),
        name: None,
    };

    let client = connect_client(client_channel, config, async |cx| {
        load_session(&cx, SessionId::new("prior"), "/workspace").await?;

        Ok(())
    });
    drive(run_mock_agent(agent_channel, script), client)
        .await
        .expect("client connection succeeds");

    let surfaced = drain(&mut updates_rx);
    assert!(
        !surfaced.is_empty(),
        "load_session must re-stream the prior transcript"
    );
    assert_eq!(surfaced.len(), expected_updates);
}

#[tokio::test]
async fn resume_session_does_not_restream() {
    let script = MockScript {
        load_updates: Arc::new(vec![sample_update()]),
        ..empty_script()
    };
    let (client_channel, agent_channel) = Channel::duplex();
    let (updates_tx, mut updates_rx) = unbounded_channel();
    let config = ClientConfig {
        updates: updates_tx,
        permission: Box::new(|_request| PermissionDecision::Reject),
        name: None,
    };

    let client = connect_client(client_channel, config, async |cx| {
        resume_session(&cx, SessionId::new("prior"), "/workspace").await?;

        Ok(())
    });
    drive(run_mock_agent(agent_channel, script), client)
        .await
        .expect("client connection succeeds");

    assert!(
        drain(&mut updates_rx).is_empty(),
        "resume_session must not re-stream the transcript the load path would replay"
    );
}

#[tokio::test]
async fn permission_request_under_reject_policy_fails_closed() {
    let permission_selected = Arc::new(Mutex::new(None));
    let script = MockScript {
        request_permission: true,
        permission_selected: permission_selected.clone(),
        ..empty_script()
    };
    let (client_channel, agent_channel) = Channel::duplex();
    let (updates_tx, _updates_rx) = unbounded_channel();
    let config = ClientConfig {
        updates: updates_tx,
        permission: Box::new(|_request| PermissionDecision::Reject),
        name: None,
    };

    let client = connect_client(client_channel, config, async |cx| {
        let session_id = new_session(&cx, "/workspace").await?;

        prompt(&cx, session_id, "do the thing").await
    });
    drive(run_mock_agent(agent_channel, script), client)
        .await
        .expect("client connection succeeds");

    assert_eq!(
        *permission_selected.lock().expect("read permission slot"),
        Some(false)
    );
}

#[tokio::test]
async fn cancel_notifies_the_provider() {
    let cancelled = Arc::new(AtomicBool::new(false));
    let script = MockScript {
        cancelled: cancelled.clone(),
        ..empty_script()
    };
    let (client_channel, agent_channel) = Channel::duplex();
    let (updates_tx, _updates_rx) = unbounded_channel();
    let config = ClientConfig {
        updates: updates_tx,
        permission: Box::new(|_request| PermissionDecision::Allow),
        name: None,
    };

    let client = connect_client(client_channel, config, async |cx| {
        let session_id = new_session(&cx, "/workspace").await?;
        cancel(&cx, session_id)?;

        // A round-trip flushes the cancel notification before the connection closes.
        initialize(&cx).await?;

        Ok(())
    });
    drive(run_mock_agent(agent_channel, script), client)
        .await
        .expect("client connection succeeds");

    assert!(cancelled.load(Ordering::SeqCst));
}

#[tokio::test]
async fn operation_error_maps_to_an_acp_error() {
    let (client_channel, agent_channel) = Channel::duplex();
    let (updates_tx, _updates_rx) = unbounded_channel();
    let config = ClientConfig {
        updates: updates_tx,
        permission: Box::new(|_request| PermissionDecision::Allow),
        name: Some("erroring-client".to_owned()),
    };

    let client = connect_client(client_channel, config, async |cx| {
        initialize(&cx).await?;

        Err::<(), Error>(internal_error("operation failed deliberately"))
    });
    let error = drive(run_mock_agent(agent_channel, empty_script()), client)
        .await
        .expect_err("operation error surfaces");

    assert!(matches!(error, AcpError::Protocol(_)));
}
