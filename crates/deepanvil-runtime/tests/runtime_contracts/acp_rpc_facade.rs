#[path = "../../src/acp/rpc_facade.rs"]
mod rpc_facade;

use std::cell::Cell;
use std::future::pending;
use std::io;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use rpc_facade::{
    ACP_INGRESS_BYTE_LIMIT, ACP_INGRESS_MESSAGE_LIMIT, ACP_MAX_INBOUND_LINE_BYTES,
    ACP_MAX_OUTBOUND_FRAME_BYTES, ACP_OUTGOING_BYTE_LIMIT, ACP_OUTGOING_MESSAGE_LIMIT,
    ACP_SUPERVISOR_JOIN_DEADLINE_MS, BoundedLaneBudget, FrameDirection, HandlerCompletion,
    HandlerFuture, InboundFrame, LaneKind, OutboundReservationBarrier, ReaderAdmissionBarrier,
    RpcFacadeConfig, RpcFacadeError, SequenceScope, SequenceSeeds, TransportFrame, bounded_lane,
    spawn_local_rpc_facade, spawn_local_rpc_facade_with_response_session_resolver,
    spawn_rpc_facade, spawn_rpc_facade_with_sequence_seeds,
    spawn_rpc_facade_with_sequence_seeds_and_outbound_reservation_barrier,
    spawn_rpc_facade_with_sequence_seeds_and_reader_admission_barrier,
};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, DuplexStream, ReadBuf};
use tokio::sync::oneshot;

const TEST_TIMEOUT: Duration = Duration::from_secs(2);

#[test]
fn local_facade_sequences_non_send_session_admission_before_cancel() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let local = tokio::task::LocalSet::new();
    local.block_on(&runtime, async {
        let seen = Rc::new(Cell::new(0_u64));
        let admitted = Rc::new(tokio::sync::Notify::new());
        let handler = {
            let seen = seen.clone();
            let admitted = admitted.clone();
            Rc::new(move |frame: InboundFrame| {
                let seen = seen.clone();
                let admitted = admitted.clone();
                Box::pin(async move {
                    if frame.method() == Some("session/prompt") {
                        tokio::task::yield_now().await;
                        assert_eq!(seen.get(), 0);
                        seen.set(1);
                    } else if frame.method() == Some("session/cancel") {
                        assert_eq!(seen.get(), 1);
                        seen.set(2);
                        admitted.notify_one();
                    }
                    Ok(Box::pin(async {}) as rpc_facade::LocalHandlerCompletion)
                }) as rpc_facade::LocalHandlerFuture
            })
        };
        let (mut client, server) = tokio::io::duplex(4096);
        let (server_read, _server_write) = tokio::io::split(server);
        let (_handle, supervisor) = spawn_local_rpc_facade(
            server_read,
            RecordingWriter::short(usize::MAX),
            handler,
            RpcFacadeConfig::default(),
        );
        client
            .write_all(&request("session/prompt", 1, "local-session"))
            .await
            .unwrap();
        client
            .write_all(&request("session/cancel", 2, "local-session"))
            .await
            .unwrap();
        admitted.notified().await;
        client.shutdown().await.unwrap();
        supervisor.wait().await.unwrap();
        assert_eq!(seen.get(), 2);
    });
}

#[test]
fn local_facade_orders_cancel_before_correlated_permission_response() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let local = tokio::task::LocalSet::new();
    local.block_on(&runtime, async {
        let seen = Rc::new(Cell::new(0_u64));
        let response_seen = Rc::new(tokio::sync::Notify::new());
        let handler = {
            let seen = seen.clone();
            let response_seen = response_seen.clone();
            Rc::new(move |frame: InboundFrame| {
                let seen = seen.clone();
                let response_seen = response_seen.clone();
                Box::pin(async move {
                    if frame.method() == Some("session/cancel") {
                        tokio::task::yield_now().await;
                        assert_eq!(seen.get(), 0);
                        seen.set(1);
                    } else if frame.method().is_none() {
                        assert_eq!(
                            seen.get(),
                            1,
                            "permission response overtook earlier session cancel"
                        );
                        seen.set(2);
                        response_seen.notify_one();
                    }
                    Ok(Box::pin(async {}) as rpc_facade::LocalHandlerCompletion)
                }) as rpc_facade::LocalHandlerFuture
            })
        };
        let resolver = Arc::new(|request_id: i64| {
            (request_id == 41).then(|| "permission-session".to_string())
        });
        let (mut client, server) = tokio::io::duplex(4096);
        let (server_read, _server_write) = tokio::io::split(server);
        let (_handle, supervisor) =
            spawn_local_rpc_facade_with_response_session_resolver(
                server_read,
                RecordingWriter::short(usize::MAX),
                handler,
                resolver,
                RpcFacadeConfig::default(),
            );
        client
            .write_all(&request(
                "session/cancel",
                1,
                "permission-session",
            ))
            .await
            .unwrap();
        client
            .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":41,\"result\":{\"outcome\":{\"outcome\":\"cancelled\"}}}\n")
            .await
            .unwrap();
        response_seen.notified().await;
        client.shutdown().await.unwrap();
        supervisor.wait().await.unwrap();
        assert_eq!(seen.get(), 2);
    });
}

fn request(method: &str, id: u64, session_id: &str) -> Vec<u8> {
    format!(
        "{{\"jsonrpc\":\"2.0\",\"id\":{id},\"method\":\"{method}\",\"params\":{{\"sessionId\":\"{session_id}\"}}}}\n"
    )
    .into_bytes()
}

fn response(id: u64, value: &str) -> Vec<u8> {
    format!("{{\"jsonrpc\":\"2.0\",\"id\":{id},\"result\":\"{value}\"}}\n").into_bytes()
}

fn request_with_encoded_len(target: usize, id: u64, session_id: &str) -> Vec<u8> {
    let prefix = format!(
        "{{\"jsonrpc\":\"2.0\",\"id\":{id},\"method\":\"session/prompt\",\"params\":{{\"sessionId\":\"{session_id}\",\"padding\":\""
    );
    let suffix = "\"}}\n";
    assert!(prefix.len() + suffix.len() <= target);
    let mut encoded = Vec::with_capacity(target);
    encoded.extend_from_slice(prefix.as_bytes());
    encoded.resize(target - suffix.len(), b'x');
    encoded.extend_from_slice(suffix.as_bytes());
    assert_eq!(encoded.len(), target);
    encoded
}

fn pending_input() -> (DuplexStream, DuplexStream) {
    tokio::io::duplex(1024)
}

fn immediate_handler() -> Arc<dyn Fn(InboundFrame) -> HandlerFuture + Send + Sync> {
    Arc::new(|_| Box::pin(async { Ok(Box::pin(async {}) as HandlerCompletion) }) as HandlerFuture)
}

fn recording_handler(
    seen: Arc<Mutex<Vec<(u64, u64, String, String)>>>,
    expected: usize,
    admissions_done: Arc<tokio::sync::Notify>,
) -> Arc<dyn Fn(InboundFrame) -> HandlerFuture + Send + Sync> {
    Arc::new(move |frame| {
        let seen = seen.clone();
        let admissions_done = admissions_done.clone();
        Box::pin(async move {
            if frame.method() == Some("session/prompt") {
                // Make the later cancel runnable first. The per-session gate must
                // still keep its handler behind this earlier prompt.
                for _ in 0..32 {
                    tokio::task::yield_now().await;
                }
            }
            let mut seen = seen.lock().unwrap();
            seen.push((
                frame.sequence(),
                frame.session_sequence().unwrap(),
                frame.session_id().unwrap().to_owned(),
                frame.method().unwrap().to_owned(),
            ));
            if seen.len() == expected {
                admissions_done.notify_one();
            }
            drop(seen);
            Ok(Box::pin(async {}) as HandlerCompletion)
        })
    })
}

#[tokio::test]
async fn same_session_prompt_precedes_later_cancel_when_handlers_reverse_schedule() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let admissions_done = Arc::new(tokio::sync::Notify::new());
    let (mut client, server) = pending_input();
    let (server_read, _server_write) = tokio::io::split(server);
    let (_handle, supervisor) = spawn_rpc_facade(
        server_read,
        RecordingWriter::short(usize::MAX),
        recording_handler(seen.clone(), 2, admissions_done.clone()),
        RpcFacadeConfig::default(),
    );

    client
        .write_all(&request("session/prompt", 1, "session-a"))
        .await
        .unwrap();
    client
        .write_all(&request("session/cancel", 2, "session-a"))
        .await
        .unwrap();
    admissions_done.notified().await;
    client.shutdown().await.unwrap();

    let report = tokio::time::timeout(TEST_TIMEOUT, supervisor.wait())
        .await
        .expect("supervisor hung")
        .expect("clean EOF");
    assert!(report.reader_joined && report.scheduler_joined && report.writer_joined);
    assert_eq!(
        *seen.lock().unwrap(),
        vec![
            (0, 0, "session-a".to_owned(), "session/prompt".to_owned()),
            (1, 1, "session-a".to_owned(), "session/cancel".to_owned()),
        ]
    );
}

#[tokio::test]
async fn cancel_admission_runs_after_prompt_admission_while_prompt_completion_is_pending() {
    let prompt_admitted = Arc::new(tokio::sync::Notify::new());
    let cancel_admitted = Arc::new(tokio::sync::Notify::new());
    let release_prompt_completion = Arc::new(tokio::sync::Notify::new());
    let handler = {
        let prompt_admitted = prompt_admitted.clone();
        let cancel_admitted = cancel_admitted.clone();
        let release_prompt_completion = release_prompt_completion.clone();
        Arc::new(move |frame: InboundFrame| {
            let prompt_admitted = prompt_admitted.clone();
            let cancel_admitted = cancel_admitted.clone();
            let release_prompt_completion = release_prompt_completion.clone();
            Box::pin(async move {
                match frame.method() {
                    Some("session/prompt") => {
                        prompt_admitted.notify_one();
                        Ok(Box::pin(async move {
                            release_prompt_completion.notified().await;
                        }) as HandlerCompletion)
                    }
                    Some("session/cancel") => {
                        cancel_admitted.notify_one();
                        Ok(Box::pin(async {}) as HandlerCompletion)
                    }
                    method => panic!("unexpected method: {method:?}"),
                }
            }) as HandlerFuture
        })
    };
    let (mut client, server) = pending_input();
    let (server_read, _server_write) = tokio::io::split(server);
    let (_handle, supervisor) = spawn_rpc_facade(
        server_read,
        RecordingWriter::short(usize::MAX),
        handler,
        RpcFacadeConfig::default(),
    );

    client
        .write_all(&request("session/prompt", 50, "session-a"))
        .await
        .unwrap();
    prompt_admitted.notified().await;
    client
        .write_all(&request("session/cancel", 51, "session-a"))
        .await
        .unwrap();
    tokio::time::timeout(TEST_TIMEOUT, cancel_admitted.notified())
        .await
        .expect("cancel admission was blocked by prompt completion");

    release_prompt_completion.notify_waiters();
    client.shutdown().await.unwrap();
    supervisor.wait().await.unwrap();
}

#[tokio::test]
async fn inbound_lane_enforces_message_and_aggregate_byte_limits_and_releases_budget() {
    assert_eq!(ACP_INGRESS_MESSAGE_LIMIT, 64);
    assert_eq!(ACP_INGRESS_BYTE_LIMIT, 16_777_216);

    let (messages, mut message_rx) = bounded_lane(
        LaneKind::Ingress,
        ACP_INGRESS_MESSAGE_LIMIT,
        ACP_INGRESS_BYTE_LIMIT,
    );
    for value in 0..ACP_INGRESS_MESSAGE_LIMIT {
        messages.try_send(value, 1).unwrap();
    }
    assert!(matches!(
        messages.try_send(ACP_INGRESS_MESSAGE_LIMIT, 1),
        Err(RpcFacadeError::Capacity {
            lane: LaneKind::Ingress,
            budget: BoundedLaneBudget::Messages,
        })
    ));
    assert_eq!(message_rx.recv().await.unwrap(), 0);
    messages.try_send(ACP_INGRESS_MESSAGE_LIMIT, 1).unwrap();

    let (bytes, mut byte_rx) = bounded_lane(LaneKind::Ingress, 2, ACP_INGRESS_BYTE_LIMIT);
    bytes.try_send("first", ACP_INGRESS_BYTE_LIMIT).unwrap();
    assert!(matches!(
        bytes.try_send("second", 1),
        Err(RpcFacadeError::Capacity {
            lane: LaneKind::Ingress,
            budget: BoundedLaneBudget::Bytes,
        })
    ));
    assert_eq!(byte_rx.recv().await.unwrap(), "first");
    bytes.try_send("second", 1).unwrap();
}

#[tokio::test]
async fn outbound_lane_enforces_message_and_aggregate_byte_limits_and_releases_budget() {
    assert_eq!(ACP_OUTGOING_MESSAGE_LIMIT, 256);
    assert_eq!(ACP_OUTGOING_BYTE_LIMIT, 33_554_432);

    let (messages, mut message_rx) = bounded_lane(
        LaneKind::Outgoing,
        ACP_OUTGOING_MESSAGE_LIMIT,
        ACP_OUTGOING_BYTE_LIMIT,
    );
    for value in 0..ACP_OUTGOING_MESSAGE_LIMIT {
        messages.try_send(value, 1).unwrap();
    }
    assert!(matches!(
        messages.try_send(ACP_OUTGOING_MESSAGE_LIMIT, 1),
        Err(RpcFacadeError::Capacity {
            lane: LaneKind::Outgoing,
            budget: BoundedLaneBudget::Messages,
        })
    ));
    assert_eq!(message_rx.recv().await.unwrap(), 0);
    messages.try_send(ACP_OUTGOING_MESSAGE_LIMIT, 1).unwrap();

    let (bytes, mut byte_rx) = bounded_lane(LaneKind::Outgoing, 2, ACP_OUTGOING_BYTE_LIMIT);
    bytes.try_send("first", ACP_OUTGOING_BYTE_LIMIT).unwrap();
    assert!(matches!(
        bytes.try_send("second", 1),
        Err(RpcFacadeError::Capacity {
            lane: LaneKind::Outgoing,
            budget: BoundedLaneBudget::Bytes,
        })
    ));
    assert_eq!(byte_rx.recv().await.unwrap(), "first");
    bytes.try_send("second", 1).unwrap();
}

#[tokio::test]
async fn stalled_handler_completions_hold_the_64_message_ingress_budget() {
    let admissions = Arc::new(AtomicUsize::new(0));
    let all_admitted = Arc::new(tokio::sync::Notify::new());
    let handler = {
        let admissions = admissions.clone();
        let all_admitted = all_admitted.clone();
        Arc::new(move |_| {
            let admissions = admissions.clone();
            let all_admitted = all_admitted.clone();
            Box::pin(async move {
                if admissions.fetch_add(1, Ordering::AcqRel) + 1 == ACP_INGRESS_MESSAGE_LIMIT {
                    all_admitted.notify_one();
                }
                Ok(Box::pin(pending()) as HandlerCompletion)
            }) as HandlerFuture
        })
    };
    let (mut client, server) = tokio::io::duplex(64 * 1024);
    let (server_read, _server_write) = tokio::io::split(server);
    let (_handle, supervisor) = spawn_rpc_facade(
        server_read,
        RecordingWriter::short(usize::MAX),
        handler,
        RpcFacadeConfig::default(),
    );
    for id in 0..ACP_INGRESS_MESSAGE_LIMIT {
        client
            .write_all(&request("session/prompt", id as u64, "session-a"))
            .await
            .unwrap();
    }
    all_admitted.notified().await;
    client
        .write_all(&request(
            "session/cancel",
            ACP_INGRESS_MESSAGE_LIMIT as u64,
            "session-a",
        ))
        .await
        .unwrap();

    assert!(matches!(
        tokio::time::timeout(TEST_TIMEOUT, supervisor.wait())
            .await
            .expect("65th frame did not seal ingress"),
        Err(RpcFacadeError::Capacity {
            lane: LaneKind::Ingress,
            budget: BoundedLaneBudget::Messages,
        })
    ));
}

#[tokio::test]
async fn stalled_handler_completions_hold_the_16_mib_ingress_byte_budget() {
    let admissions = Arc::new(AtomicUsize::new(0));
    let all_admitted = Arc::new(tokio::sync::Notify::new());
    let handler = {
        let admissions = admissions.clone();
        let all_admitted = all_admitted.clone();
        Arc::new(move |_| {
            let admissions = admissions.clone();
            let all_admitted = all_admitted.clone();
            Box::pin(async move {
                if admissions.fetch_add(1, Ordering::AcqRel) + 1 == 2 {
                    all_admitted.notify_one();
                }
                Ok(Box::pin(pending()) as HandlerCompletion)
            }) as HandlerFuture
        })
    };
    let (mut client, server) = tokio::io::duplex(64 * 1024);
    let (server_read, _server_write) = tokio::io::split(server);
    let (_handle, supervisor) = spawn_rpc_facade(
        server_read,
        RecordingWriter::short(usize::MAX),
        handler,
        RpcFacadeConfig::default(),
    );
    for id in 0..2 {
        client
            .write_all(&request_with_encoded_len(
                ACP_MAX_INBOUND_LINE_BYTES,
                id,
                "session-a",
            ))
            .await
            .unwrap();
    }
    all_admitted.notified().await;
    client
        .write_all(&request("session/cancel", 2, "session-a"))
        .await
        .unwrap();

    assert!(matches!(
        tokio::time::timeout(TEST_TIMEOUT, supervisor.wait())
            .await
            .expect("byte-over-limit frame did not seal ingress"),
        Err(RpcFacadeError::Capacity {
            lane: LaneKind::Ingress,
            budget: BoundedLaneBudget::Bytes,
        })
    ));
}

#[tokio::test]
async fn outbound_capacity_rejection_seals_transport_instead_of_dropping_frame() {
    let (_client, server) = pending_input();
    let (server_read, _server_write) = tokio::io::split(server);
    let writer = RecordingWriter::pending();
    let writer_state = writer.state.clone();
    let (handle, supervisor) = spawn_rpc_facade(
        server_read,
        writer,
        immediate_handler(),
        RpcFacadeConfig::default(),
    );
    let mut receipts = Vec::new();
    receipts.push(
        handle
            .enqueue(TransportFrame::new(
                FrameDirection::AgentToClient,
                response(0, "pending"),
            ))
            .unwrap(),
    );
    for _ in 0..128 {
        if writer_state.lock().unwrap().write_calls > 0 {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert!(writer_state.lock().unwrap().write_calls > 0);
    for id in 1..ACP_OUTGOING_MESSAGE_LIMIT {
        receipts.push(
            handle
                .enqueue(TransportFrame::new(
                    FrameDirection::AgentToClient,
                    response(id as u64, "queued"),
                ))
                .unwrap(),
        );
    }
    assert!(matches!(
        handle.enqueue(TransportFrame::new(
            FrameDirection::AgentToClient,
            response(ACP_OUTGOING_MESSAGE_LIMIT as u64, "over-limit"),
        )),
        Err(RpcFacadeError::Capacity {
            lane: LaneKind::Outgoing,
            budget: BoundedLaneBudget::Messages,
        })
    ));
    assert!(matches!(
        handle.enqueue(TransportFrame::new(
            FrameDirection::AgentToClient,
            response(ACP_OUTGOING_MESSAGE_LIMIT as u64 + 1, "sealed"),
        )),
        Err(RpcFacadeError::Sealed)
    ));
    drop(receipts);
    assert!(matches!(
        tokio::time::timeout(TEST_TIMEOUT, supervisor.wait())
            .await
            .expect("outbound saturation did not wake supervisor"),
        Err(RpcFacadeError::Capacity {
            lane: LaneKind::Outgoing,
            budget: BoundedLaneBudget::Messages,
        })
    ));
}

#[tokio::test]
async fn writer_uses_write_all_across_short_writes_then_flushes_before_ack() {
    let (client, server) = pending_input();
    let (server_read, _server_write) = tokio::io::split(server);
    let writer = RecordingWriter::short(3);
    let state = writer.state.clone();
    let (handle, supervisor) = spawn_rpc_facade(
        server_read,
        writer,
        immediate_handler(),
        RpcFacadeConfig::default(),
    );

    let expected = response(7, "short-write");
    let receipt = handle
        .enqueue(TransportFrame::new(
            FrameDirection::AgentToClient,
            expected.clone(),
        ))
        .unwrap();
    assert_eq!(receipt.sequence(), 0);
    let ack = tokio::time::timeout(TEST_TIMEOUT, receipt.ack())
        .await
        .expect("writer hung")
        .expect("write acknowledged");
    assert_eq!(ack.sequence, 0);
    assert_eq!(ack.encoded_bytes, expected.len());
    let state = state.lock().unwrap();
    assert_eq!(state.bytes, expected);
    assert!(state.write_calls > 1, "test did not exercise short writes");
    assert_eq!(state.flush_calls, 1);
    drop(state);

    drop(client);
    supervisor.shutdown().await.unwrap();
}

#[tokio::test]
async fn write_all_failure_is_returned_to_the_correlated_receipt() {
    let (_client, server) = pending_input();
    let (server_read, _server_write) = tokio::io::split(server);
    let (handle, supervisor) = spawn_rpc_facade(
        server_read,
        RecordingWriter::fail_write_after(5),
        immediate_handler(),
        RpcFacadeConfig::default(),
    );

    let receipt = handle
        .enqueue(TransportFrame::new(
            FrameDirection::AgentToClient,
            response(9, "write-fails"),
        ))
        .unwrap();
    assert!(matches!(
        receipt.ack().await,
        Err(RpcFacadeError::Write { sequence: 0, .. })
    ));
    assert!(supervisor.wait().await.is_err());
}

#[tokio::test]
async fn flush_failure_is_returned_to_the_correlated_receipt() {
    let (_client, server) = pending_input();
    let (server_read, _server_write) = tokio::io::split(server);
    let (handle, supervisor) = spawn_rpc_facade(
        server_read,
        RecordingWriter::fail_flush(),
        immediate_handler(),
        RpcFacadeConfig::default(),
    );

    let receipt = handle
        .enqueue(TransportFrame::new(
            FrameDirection::AgentToClient,
            response(10, "flush-fails"),
        ))
        .unwrap();
    assert!(matches!(
        receipt.ack().await,
        Err(RpcFacadeError::Flush { sequence: 0, .. })
    ));
    assert!(supervisor.wait().await.is_err());
}

#[tokio::test]
async fn permanently_pending_writer_is_bounded_by_the_injected_deadline() {
    let (_client, server) = pending_input();
    let (server_read, _server_write) = tokio::io::split(server);
    let config = RpcFacadeConfig {
        write_flush_deadline: Duration::from_millis(20),
        supervisor_join_deadline: Duration::from_millis(100),
    };
    let (handle, supervisor) = spawn_rpc_facade(
        server_read,
        RecordingWriter::pending(),
        immediate_handler(),
        config,
    );

    let receipt = handle
        .enqueue(TransportFrame::new(
            FrameDirection::AgentToClient,
            response(11, "pending"),
        ))
        .unwrap();
    assert!(matches!(
        tokio::time::timeout(TEST_TIMEOUT, receipt.ack()).await,
        Ok(Err(RpcFacadeError::Timeout {
            sequence: Some(0),
            ..
        }))
    ));
    assert!(
        tokio::time::timeout(TEST_TIMEOUT, supervisor.wait())
            .await
            .expect("supervisor hung")
            .is_err()
    );
}

#[tokio::test]
async fn inbound_frame_above_limit_is_rejected_and_seals_ingress() {
    assert_eq!(ACP_MAX_INBOUND_LINE_BYTES, 8_388_608);
    let (mut client, server) = tokio::io::duplex(64 * 1024);
    let (server_read, _server_write) = tokio::io::split(server);
    let (handle, supervisor) = spawn_rpc_facade(
        server_read,
        RecordingWriter::short(usize::MAX),
        immediate_handler(),
        RpcFacadeConfig::default(),
    );
    let write = tokio::spawn(async move {
        client
            .write_all(&vec![b'x'; ACP_MAX_INBOUND_LINE_BYTES + 1])
            .await
            .unwrap();
        client.shutdown().await.unwrap();
    });

    assert!(matches!(
        tokio::time::timeout(TEST_TIMEOUT, supervisor.wait())
            .await
            .expect("supervisor hung"),
        Err(RpcFacadeError::Oversize {
            direction: FrameDirection::ClientToAgent,
            ..
        })
    ));
    write.await.unwrap();
    assert!(matches!(
        handle.enqueue(TransportFrame::new(
            FrameDirection::AgentToClient,
            response(12, "sealed")
        )),
        Err(RpcFacadeError::Sealed)
    ));
}

#[tokio::test]
async fn inbound_frame_limit_stops_an_unbounded_line_without_waiting_for_eof() {
    let (_handle, supervisor) = spawn_rpc_facade(
        tokio::io::repeat(b'x'),
        RecordingWriter::short(usize::MAX),
        immediate_handler(),
        RpcFacadeConfig::default(),
    );

    assert!(matches!(
        tokio::time::timeout(TEST_TIMEOUT, supervisor.wait())
            .await
            .expect("unbounded line was not cut off"),
        Err(RpcFacadeError::Oversize {
            direction: FrameDirection::ClientToAgent,
            ..
        })
    ));
}

#[tokio::test]
async fn outbound_frame_above_limit_seals_transport_instead_of_dropping_frame() {
    assert_eq!(ACP_MAX_OUTBOUND_FRAME_BYTES, 8_388_608);
    let (_client, server) = pending_input();
    let (server_read, _server_write) = tokio::io::split(server);
    let (handle, supervisor) = spawn_rpc_facade(
        server_read,
        RecordingWriter::short(usize::MAX),
        immediate_handler(),
        RpcFacadeConfig::default(),
    );

    assert!(matches!(
        handle.enqueue(TransportFrame::new(
            FrameDirection::AgentToClient,
            vec![b'x'; ACP_MAX_OUTBOUND_FRAME_BYTES + 1]
        )),
        Err(RpcFacadeError::Oversize {
            direction: FrameDirection::AgentToClient,
            ..
        })
    ));
    assert!(matches!(
        handle.enqueue(TransportFrame::new(
            FrameDirection::AgentToClient,
            response(13, "sealed")
        )),
        Err(RpcFacadeError::Sealed)
    ));
    assert!(matches!(
        tokio::time::timeout(TEST_TIMEOUT, supervisor.wait())
            .await
            .expect("oversize outbound frame did not seal transport"),
        Err(RpcFacadeError::Oversize {
            direction: FrameDirection::AgentToClient,
            ..
        })
    ));
}

#[tokio::test]
async fn outbound_direction_is_validated_before_queueing() {
    let (_client, server) = pending_input();
    let (server_read, _server_write) = tokio::io::split(server);
    let (handle, supervisor) = spawn_rpc_facade(
        server_read,
        RecordingWriter::short(usize::MAX),
        immediate_handler(),
        RpcFacadeConfig::default(),
    );

    assert!(matches!(
        handle.enqueue(TransportFrame::new(
            FrameDirection::ClientToAgent,
            request("session/prompt", 13, "session-a")
        )),
        Err(RpcFacadeError::Direction {
            expected: FrameDirection::AgentToClient,
            actual: FrameDirection::ClientToAgent,
        })
    ));
    supervisor.shutdown().await.unwrap();
}

#[tokio::test]
async fn malformed_inbound_json_is_a_protocol_error() {
    let (mut client, server) = pending_input();
    let (server_read, _server_write) = tokio::io::split(server);
    let (_handle, supervisor) = spawn_rpc_facade(
        server_read,
        RecordingWriter::short(usize::MAX),
        immediate_handler(),
        RpcFacadeConfig::default(),
    );
    client.write_all(b"not-json\n").await.unwrap();

    assert!(matches!(
        supervisor.wait().await,
        Err(RpcFacadeError::Protocol { .. })
    ));
}

#[tokio::test]
async fn inbound_sequences_are_global_monotonic_and_session_local_monotonic() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let admissions_done = Arc::new(tokio::sync::Notify::new());
    let (mut client, server) = pending_input();
    let (server_read, _server_write) = tokio::io::split(server);
