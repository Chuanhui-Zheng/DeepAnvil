//! Durable contract for the `/rewind` transcript records.
//!
//! Proves:
//! - `session.rewind` markers fold into the loaded transcript (kept counts cut
//!   messages/compactions/summaries) and later appends still replay correctly.
//! - Code-only rewind records (`conversation: None`) never cut the transcript.
//! - A rewind record that cannot be applied is skipped.
//! - A rewind to a message from before a compaction cuts the conversation as
//!   it stood then.
//! - `session.snapshot` records are audit-only: they never change messages.
//! - `read_transcript_until_effective` / `read_transcript_before_message`
//!   operate on the rewind-folded effective history, not the raw log.
//! - `read_effective_user_messages` enumerates effective user prompts
//!   (including pinned headless prompts) and skips internal image-analysis
//!   sidecars.
//! - Old transcripts without the new records load unchanged.

use std::collections::BTreeMap;
use std::path::PathBuf;

use chrono::Utc;
use deepanvil_core::conversation::{IMAGE_ANALYSIS_MESSAGE_PREFIX, Message};
use deepanvil_core::thread_identity::TurnId;

use super::writer::read_transcript;
use super::{
    BlobRef, ConversationRewindRecord, FileSnapshotRecord, RewindFilesSummary, SessionRewindRecord,
    SessionTranscript, SessionWriter,
};

struct Fixture {
    _cwd: tempfile::TempDir,
    session_id: String,
    path: PathBuf,
    writer: SessionWriter,
}

impl Fixture {
    fn new() -> Self {
        let cwd = tempfile::tempdir().expect("temporary cwd");
        let meta = crate::history::create_meta(cwd.path(), "mock", None, "rewind contract");
        let session_id = meta.session_id.clone();
        let writer = SessionWriter::start_from_meta(meta).expect("start transcript");
        let path = writer.path().to_path_buf();
        Self {
            _cwd: cwd,
            session_id,
            path,
            writer,
        }
    }

    fn transcript(&self) -> SessionTranscript {
        read_transcript(&self.path).expect("load transcript")
    }

    fn message_ids(&self) -> Vec<String> {
        std::fs::read_to_string(&self.path)
            .expect("read transcript bytes")
            .lines()
            .filter_map(|line| {
                let value: serde_json::Value = serde_json::from_str(line).ok()?;
                if value["type"] != "conversation.message" {
                    return None;
                }
                value["id"].as_str().map(str::to_string)
            })
            .collect()
    }

    fn last_message_id(&self) -> String {
        self.message_ids().pop().expect("persisted message id")
    }

    fn append_user(&mut self, content: &str) -> String {
        self.writer.enter_turn(TurnId::new());
        self.writer
            .append_message(&Message::user(content.to_string()))
            .expect("append user message");
        self.last_message_id()
    }

    fn append_assistant(&mut self, content: &str) -> String {
        self.writer
            .append_message(&Message::Assistant {
                cut_short: None,
                content: Some(content.to_string()),
                reasoning_content: None,
                tool_calls: Vec::new(),
                pinned: false,
            })
            .expect("append assistant message");
        self.last_message_id()
    }

    fn append_turn(&mut self, user: &str, assistant: &str) -> (String, String) {
        let user_id = self.append_user(user);
        let assistant_id = self.append_assistant(assistant);
        (user_id, assistant_id)
    }

    fn append_rewind(&mut self, at_message_id: &str, kept_messages: u32) {
        self.writer
            .append_session_rewind(rewind_record(
                &self.session_id,
                at_message_id,
                kept_messages,
            ))
            .expect("append session.rewind record");
    }
}

fn rewind_record(session_id: &str, at_message_id: &str, kept_messages: u32) -> SessionRewindRecord {
    SessionRewindRecord {
        schema_version: 1,
        session_id: session_id.to_string(),
        rewind_id: "rw_contract_1".to_string(),
        at_message_id: at_message_id.to_string(),
        kept_messages,
        kept_compactions: 0,
        kept_summaries: 0,
        dropped_messages: 0,
        conversation: Some(ConversationRewindRecord {
            kind: "truncate".to_string(),
            summary: None,
            summary_usage: None,
        }),
        files: Some(RewindFilesSummary {
            restored: 1,
            deleted: 0,
            skipped: 0,
        }),
        recorded_at: Utc::now(),
    }
}

fn snapshot_record(session_id: &str, at_message_id: &str) -> FileSnapshotRecord {
    FileSnapshotRecord {
        created_directories: Vec::new(),
        schema_version: 1,
        snapshot_id: "snap_contract_1".to_string(),
        session_id: session_id.to_string(),
        at_message_id: at_message_id.to_string(),
        turn_id: Some("turn_contract_1".to_string()),
        ordinal: 3,
        root: "/tmp/workspace".to_string(),
        workspace_fingerprint: Some("dev:1,ino:2".to_string()),
        complete: true,
        start_digest: Some("sha256:start".to_string()),
        end_digest: Some("sha256:end".to_string()),
        files: BTreeMap::from([(
            "src/a.rs".to_string(),
            super::SnapshotFileEntry {
                pre: Some(BlobRef {
                    sha256: "ab12".to_string(),
                    size: 812,
                    mode: Some(0o644),
                    encoding: "raw".to_string(),
                }),
                post_sha256: Some("cd34".to_string()),
            },
        )]),
        change_stats: Some(super::SnapshotChangeStats {
            files: 1,
            insertions: 41,
            deletions: 7,
            omitted: false,
        }),
        untracked: vec!["docs/x.md".to_string()],
        limitations: vec!["observation_budget".to_string()],
        recorded_at: Utc::now(),
    }
}

fn retention_record(
    session_id: &str,
    evicted_through_ordinal: u32,
) -> super::SnapshotRetentionRecord {
    super::SnapshotRetentionRecord {
        schema_version: 1,
        session_id: session_id.to_string(),
        evicted_through_ordinal,
        evicted_snapshots: None,
        recorded_at: Utc::now(),
    }
}

fn summarize_rewind_record(
    session_id: &str,
    at_message_id: &str,
    kind: &str,
    kept_messages: u32,
    dropped_messages: u32,
    summary: &str,
) -> SessionRewindRecord {
    SessionRewindRecord {
        schema_version: 1,
        session_id: session_id.to_string(),
        rewind_id: format!("rw_{kind}"),
        at_message_id: at_message_id.to_string(),
        kept_messages,
        kept_compactions: 0,
        kept_summaries: 0,
        dropped_messages,
        conversation: Some(ConversationRewindRecord {
            kind: kind.to_string(),
            summary: Some(summary.to_string()),
            summary_usage: None,
        }),
        files: None,
        recorded_at: Utc::now(),
    }
}

fn message_text(message: &Message) -> String {
    match message {
        Message::System { content, .. }
        | Message::User { content, .. }
        | Message::Tool { content, .. } => content.clone(),
        Message::Assistant { content, .. } => content.clone().unwrap_or_default(),
    }
}

fn texts(transcript: &SessionTranscript) -> Vec<String> {
    transcript.messages.iter().map(message_text).collect()
}

#[test]
fn rewind_marker_truncates_folded_transcript_and_later_appends_survive() {
    crate::history::with_redirected_deepanvil_home("rewind-fold", |_home| {
        let mut fixture = Fixture::new();
        let (user_one, _) = fixture.append_turn("first", "first reply");
        let (user_two, _) = fixture.append_turn("second", "second reply");
        assert_eq!(fixture.message_ids().len(), 4);

        fixture.append_rewind(&user_two, 2);

        let transcript = fixture.transcript();
        assert_eq!(
            texts(&transcript),
            ["first".to_string(), "first reply".to_string()]
        );

        // Append-only: a message written after the marker belongs to the
        // rewound history and must replay after the cut.
        let post_rewind = fixture.append_user("after rewind");
        assert_ne!(post_rewind, user_one);
        let transcript = fixture.transcript();
        assert_eq!(
            texts(&transcript),
            [
                "first".to_string(),
                "first reply".to_string(),
                "after rewind".to_string()
            ]
        );
    });
}

#[test]
fn snapshot_records_are_audit_only_and_code_only_rewinds_do_not_truncate() {
    crate::history::with_redirected_deepanvil_home("rewind-audit", |_home| {
        let mut fixture = Fixture::new();
        let (user_one, _assistant_one) = fixture.append_turn("one", "one reply");
        fixture
            .writer
            .append_file_snapshot(snapshot_record(&fixture.session_id, &user_one))
            .expect("append session.snapshot record");

        let snapshots = super::read_snapshots(&fixture.path).expect("read snapshots");
        assert_eq!(snapshots.len(), 1);
        let snapshot = &snapshots[0];
        assert_eq!(snapshot.snapshot_id, "snap_contract_1");
        assert_eq!(snapshot.at_message_id, user_one);
        assert_eq!(snapshot.ordinal, 3);
        assert!(snapshot.complete);
        let entry = snapshot.files.get("src/a.rs").expect("file entry");
        let pre = entry.pre.as_ref().expect("pre-image reference");
        assert_eq!(pre.sha256, "ab12");
        assert_eq!(pre.size, 812);
        assert_eq!(pre.mode, Some(0o644));
        assert_eq!(pre.encoding, "raw");
        assert_eq!(entry.post_sha256.as_deref(), Some("cd34"));
        assert_eq!(snapshots[0].untracked, ["docs/x.md"]);
        assert_eq!(snapshots[0].limitations, ["observation_budget"]);

        // The audit record never changes the folded conversation.
        assert_eq!(
            texts(&fixture.transcript()),
            ["one".to_string(), "one reply".to_string()]
        );

        // A code-only rewind (files restored, no conversation cut) is audit
        // data: kept counts are zero and must not truncate the transcript.
        let mut code_only = rewind_record(&fixture.session_id, &user_one, 0);
        code_only.conversation = None;
        fixture
            .writer
            .append_session_rewind(code_only)
            .expect("append code-only rewind record");
        assert_eq!(
            texts(&fixture.transcript()),
            ["one".to_string(), "one reply".to_string()]
        );
    });
}

#[test]
fn read_transcript_until_effective_uses_the_rewound_history() {
    crate::history::with_redirected_deepanvil_home("rewind-until-effective", |_home| {
        let mut fixture = Fixture::new();
        let (_user_one, assistant_one) = fixture.append_turn("first", "first reply");
        let (user_two, _) = fixture.append_turn("second", "second reply");
        let ids = fixture.message_ids();
        assert_eq!(ids.len(), 4);

        fixture.append_rewind(&user_two, 2);
        let post_rewind = fixture.append_user("after rewind");

        // The effective history is [first, first reply, after rewind]; the
        // third raw message (user_two) was rewound away.
        let effective = super::read_transcript_until_effective(&fixture.path, &post_rewind)
            .expect("effective transcript through the appended message");
        assert_eq!(
            texts(&effective),
            [
                "first".to_string(),
                "first reply".to_string(),
                "after rewind".to_string()
            ]
        );

        let until_first_turn =
            super::read_transcript_until_effective(&fixture.path, &assistant_one)
                .expect("until first turn");
        assert_eq!(
            texts(&until_first_turn),
            ["first".to_string(), "first reply".to_string()]
        );

        // A message that a later rewind removed is not part of the effective
        // history, so it can never be a boundary.
        let error = super::read_transcript_until_effective(&fixture.path, &user_two)
            .expect_err("rewound-away message must not match");
        assert_eq!(error.kind(), std::io::ErrorKind::NotFound);
        assert!(
            error
                .to_string()
                .contains(&format!("no saved message matches '{user_two}'")),
            "unexpected error: {error}"
        );
    });
}

/// A rewind record that cannot be applied, of a kind this version does not
/// know or with counts past the end of the conversation, does not make the
/// conversation impossible to open: it is skipped, and the conversation
/// loads as it was before it, with what came after it.
#[test]
fn a_rewind_that_cannot_be_applied_is_skipped() {
    crate::history::with_redirected_deepanvil_home("rewind-unknown-kind", |_home| {
        let mut fixture = Fixture::new();
        let (user_one, _) = fixture.append_turn("hello", "hi");
        let mut record = rewind_record(&fixture.session_id, &user_one, 0);
        record.conversation = Some(ConversationRewindRecord {
            kind: "future_mode".to_string(),
            summary: Some("summarized".to_string()),
            summary_usage: None,
        });
        fixture
            .writer
            .append_session_rewind(record)
            .expect("append reserved-kind rewind record");
        fixture.append_rewind("", 9);
        fixture.append_turn("again", "hi again");

        assert_eq!(
            texts(&fixture.transcript()),
            ["hello", "hi", "again", "hi again"]
        );
        let warnings = super::skipped_rewind_warnings(&fixture.path).expect("warnings");
        assert_eq!(warnings.len(), 2, "{warnings:?}");
        assert!(warnings[0].contains("its kind 'future_mode' is not known"));
        assert!(warnings[1].contains("kept_messages=9 > 2"));
        assert!(warnings.iter().all(|warning| warning.ends_with(
            "so it was skipped: the conversation is loaded as it was before that rewind, with \
             what came after it"
        )));
    });
}

/// The summary a conversation inherits from the one it was started from,
/// as a fork does, stands before its first messages, so a cut among them
/// keeps it; earlier versions saved it after them, counting them. A
/// rolling summary follows its compaction, as every other summary record
/// does, so even with the same counts it stays where it was saved, and a
/// cut before it removes it.
#[test]
fn only_an_inherited_summary_stands_before_the_messages() {
    crate::history::with_redirected_deepanvil_home("inherited-summary", |_home| {
        for rolling in [false, true] {
            let mut fixture = Fixture::new();
            fixture.append_turn("first", "first reply");
            let (second, _) = fixture.append_turn("second", "second reply");
            if rolling {
                fixture.writer.append_compaction(4, 4).expect("compaction");
            }
            let summary = deepanvil_core::conversation::SummaryState {
                baseline: Some("what came before".to_string()),
                ..Default::default()
            };
            fixture
                .writer
                .append_summary_state(4, 4, "what came before", &summary)
                .expect("summary");
            fixture.append_rewind(&second, 2);
            let transcript = fixture.transcript();
            assert_eq!(texts(&transcript), ["first", "first reply"], "{rolling}");
            assert_eq!(
                transcript.summaries.len(),
                usize::from(!rolling),
                "a rolling summary: {rolling}"
            );
        }
    });
}

/// Compacts the conversation `fixture` saved to `kept`, as `/compact` saves
/// it.
fn append_compaction(fixture: &mut Fixture, before_messages: usize, kept: &[Message]) {
    let mut compacted = deepanvil_core::conversation::Conversation::new();
    compacted.messages.extend(kept.iter().cloned());
    let identity = crate::session::ManualCompactionPersistenceIdentity {
        operation_id: crate::runtime_surface::SurfaceOperationId::try_from_bytes(
            *uuid::Uuid::now_v7().as_bytes(),
        )
        .expect("a v7 id"),
        snapshot_id: uuid::Uuid::now_v7().to_string(),
    };
    fixture
        .writer
        .append_manual_compaction_snapshot(
            &identity,
            before_messages,
            "local_truncation",
            &compacted,
        )
        .expect("append compaction snapshot");
}

/// Earlier versions saved a `/rewind` to a message from before `/compact`
/// with the counts of the conversation before the compaction. Such a file
/// opens, cut at that message of the conversation as it stood then, both
/// when the counts are past the end of the compacted conversation and when
/// they happen to fit it.
#[test]
fn a_rewind_saved_by_earlier_versions_after_compact_is_cut_at_its_message() {
    for (target, kept) in [(1, 2_u32), (2, 4)] {
        crate::history::with_redirected_deepanvil_home("rewind-after-compact", |_home| {
            let mut fixture = Fixture::new();
            let mut users = Vec::new();
            for turn in 1..=4 {
                users.push(
                    fixture
                        .append_turn(&format!("prompt {turn}"), &format!("reply {turn}"))
                        .0,
                );
            }
            let assistant = |text: &str| Message::Assistant {
                cut_short: None,
                content: Some(text.to_string()),
                reasoning_content: None,
                tool_calls: Vec::new(),
                pinned: false,
            };
            append_compaction(
                &mut fixture,
                8,
                &[Message::user("prompt 4".to_string()), assistant("reply 4")],
            );
            assert_eq!(texts(&fixture.transcript()), ["prompt 4", "reply 4"]);

            fixture.append_rewind(&users[target], kept);

            let expected = (1..=target)
                .flat_map(|turn| [format!("prompt {turn}"), format!("reply {turn}")])
                .collect::<Vec<_>>();
            assert_eq!(texts(&fixture.transcript()), expected, "kept {kept}");
            assert_eq!(
                super::read_effective_user_messages(&fixture.path)
                    .expect("effective user messages")
                    .iter()
                    .map(|message| message.prompt.clone())
                    .collect::<Vec<_>>(),
                expected
                    .iter()
                    .filter(|text| text.starts_with("prompt"))
                    .cloned()
                    .collect::<Vec<_>>(),
            );
        });
    }
}

/// The prompts history search finds in the conversation `fixture` saved.
fn searched(fixture: &Fixture) -> Vec<String> {
    use super::message_scan::{ReadBudget, SavedConversationReader, SavedRole};
    let mut budget = ReadBudget::new(u64::MAX);
    SavedConversationReader::open(&fixture.path, &mut budget)
        .expect("the file")
        .messages(|message| (message.role == SavedRole::User).then(|| message.text.to_string()))
        .expect("the messages")
}

/// The prompts and replies of `turns`.
fn turns(turns: std::ops::RangeInclusive<usize>) -> Vec<String> {
    turns
        .flat_map(|turn| [format!("prompt {turn}"), format!("reply {turn}")])
        .collect()
}

/// Four turns, then `/compact` keeping the last one; returns the ids of the
/// four prompts.
fn four_turns_compacted(fixture: &mut Fixture) -> Vec<String> {
    let users = (1..=4)
        .map(|turn| {
            fixture
                .append_turn(&format!("prompt {turn}"), &format!("reply {turn}"))
                .0
        })
        .collect();
    let reply = Message::Assistant {
        cut_short: None,
        content: Some("reply 4".to_string()),
        reasoning_content: None,
        tool_calls: Vec::new(),
        pinned: false,
    };
    append_compaction(fixture, 8, &[Message::user("prompt 4".to_string()), reply]);
    users
}

/// v0.6.5 listed the messages from before a compaction for good, and a
/// rewind to one of them gave the conversation as it was when that message
/// was sent. It saved such a rewind with the counts of that conversation,
/// also after "summarize up to here" and after a rewind that brought the
/// conversation from before the compaction back. Such a file opens as it
/// was live: cut at that message, in the conversation it was sent in.
#[test]
fn a_rewind_earlier_versions_saved_to_a_message_no_list_holds_is_cut_at_it() {
    crate::history::with_redirected_deepanvil_home("rewind-earlier-lists", |_home| {
        // Turns 1-4, /compact, turn 5, "summarize up to" prompt 5, then
        // /rewind to prompt 2: the conversation was `p1 r1`.
        let mut fixture = Fixture::new();
        let users = four_turns_compacted(&mut fixture);
        let (fifth, _) = fixture.append_turn("prompt 5", "reply 5");
        fixture
            .writer
            .append_session_rewind(summarize_rewind_record(
                &fixture.session_id,
                &fifth,
                "summarize_up_to",
                2,
                2,
                "the summary",
            ))
            .expect("summary");
        assert_eq!(
            texts(&fixture.transcript()),
            ["the summary", "prompt 5", "reply 5"]
        );
        fixture.append_rewind(&users[1], 2);
        assert_eq!(
            texts(&fixture.transcript()),
            turns(1..=1),
            "after the summary"
        );
        assert_eq!(searched(&fixture), ["prompt 1"], "after the summary");
        assert!(
            super::skipped_rewind_warnings(&fixture.path)
                .expect("warnings")
                .is_empty()
        );

        // Turns 1-4, /compact, /rewind to prompt 2, turns 5-8, then
        // /rewind to prompt 4: the conversation was `p1 r1 p2 r2 p3 r3`.
        let mut fixture = Fixture::new();
        let users = four_turns_compacted(&mut fixture);
        fixture.append_rewind(&users[1], 2);
        for turn in 5..=8 {
            fixture.append_turn(&format!("prompt {turn}"), &format!("reply {turn}"));
        }
        let mut live = turns(1..=1);
        live.extend(turns(5..=8));
        assert_eq!(texts(&fixture.transcript()), live);
        fixture.append_rewind(&users[3], 6);
        assert_eq!(
            texts(&fixture.transcript()),
            turns(1..=3),
            "after a rewind that brought the conversation back"
        );
        assert_eq!(
            searched(&fixture),
            ["prompt 1", "prompt 2", "prompt 3"],
            "after a rewind that brought the conversation back"
        );
        assert!(
            super::skipped_rewind_warnings(&fixture.path)
                .expect("warnings")
                .is_empty()
        );
    });
}

/// A rewind record that names a message no list holds, not even one from
/// before, is skipped with the warning, whatever its counts: they are of a
/// conversation this file does not have.
#[test]
fn a_rewind_to_a_message_no_list_ever_held_is_skipped() {
    crate::history::with_redirected_deepanvil_home("rewind-unknown-message", |_home| {
        let mut fixture = Fixture::new();
        fixture.append_turn("prompt 1", "reply 1");
        fixture.append_turn("prompt 2", "reply 2");
        fixture.append_rewind("item_saved_nowhere", 2);
        assert_eq!(texts(&fixture.transcript()), turns(1..=2));
        let warnings = super::skipped_rewind_warnings(&fixture.path).expect("warnings");
        assert_eq!(warnings.len(), 1, "{warnings:?}");
        assert!(
            warnings[0].contains("its message item_saved_nowhere is not in the conversation"),
            "{warnings:?}"
        );
    });
}

/// After an earlier rewind, v0.6.5 could place a summary before the message
/// it saved: its counts say where it cut. The messages between are not lost,
/// whether the message is in the list as it stands, in one from before a
/// compaction, or in one no list holds now.
#[test]
fn a_summary_saved_before_its_message_keeps_the_messages_between() {
    for kind in ["summarize_up_to", "summarize_from"] {
