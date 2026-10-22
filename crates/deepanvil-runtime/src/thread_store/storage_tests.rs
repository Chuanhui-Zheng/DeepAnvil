use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

use base64::Engine;
use deepanvil_core::conversation::{Conversation, ImageDetail, ImageInput, ImageSource, Message};
use deepanvil_core::thread_identity::TurnId;
use deepanvil_core::tool_images::SUPERSEDED_TOOL_IMAGE_NOTE;

use super::assets::{self, HydrateImages};
use super::local::sessions_dir;
use super::reader::INDEX_BUDGET;
use super::retention::{SessionRetentionPolicy, retain_sessions};
use super::types::{
    SessionRecord, SortDirection, StoredMessage, StoredSessionHealth, ThreadSortKey, ThreadStore,
};
use super::writer::{
    MAX_SESSION_LINE_BYTES, read_records, read_session_meta, read_transcript, scan_session,
    write_record_line,
};
use super::{JsonlThreadStore, SessionWriter};

// This transcript was also opened with the v0.5.24 reader.
#[test]
fn a_recorded_mcp_tool_load_is_compatible_with_v0_5_24() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("mcp-tool-load.jsonl");
    fs::write(&path, include_bytes!("fixtures/mcp-tool-load.jsonl")).unwrap();
    let transcript = read_transcript(&path).unwrap();
    assert!(transcript.meta.additional_fields.is_empty());
    assert!(transcript.messages.iter().any(|message| {
        matches!(message, Message::Tool { terminal: Some(terminal), .. }
            if terminal.mcp_tool_load.as_ref().is_some_and(|load|
                load.server == "catalog" && load.names.iter().eq(["lookup_01"])))
    }));
}

const SESSION_META: &str = r#"{"type":"session.meta","schema_version":1,"session_id":"compat","cwd":"/workspace","provider":"mock","title":"compat","created_at":"2026-11-27T00:00:00Z"}"#;
const FIRST_MESSAGE: &str = r#"{"type":"conversation.message","message":{"role":"user","content":"before compatibility marker"}}"#;
const SECOND_MESSAGE: &str = r#"{"type":"conversation.message","message":{"role":"user","content":"after compatibility marker"}}"#;
const UNKNOWN_RECORD: &str = r#"{"type":"future.thing","x":1}"#;
const SKIPPABLE_RECORD: &str = r#"{"type":"future.thing","ignorable":true}"#;

fn write_compat_session(directory: &Path, meta: &str, between: &str) -> PathBuf {
    fs::create_dir_all(directory).unwrap();
    let path = directory.join("compat.jsonl");
    fs::write(
        &path,
        format!("{meta}\n{FIRST_MESSAGE}\n{between}{SECOND_MESSAGE}\n"),
    )
    .unwrap();
    path
}

fn write_session_with_later_schema_two_meta() -> PathBuf {
    let newer = SESSION_META.replace(r#""schema_version":1"#, r#""schema_version":2"#);
    write_compat_session(&sessions_dir(), SESSION_META, &format!("{newer}\n"))
}

#[test]
fn resume_writer_refuses_a_later_schema_two_meta() {
    let root = tempfile::tempdir().unwrap();
    crate::history::with_test_deepanvil_home(root.path(), |_| {
        let path = write_session_with_later_schema_two_meta();
        let compressed = path.with_extension("jsonl.zst");
        let source = fs::read(&path).unwrap();
        let original = zstd::stream::encode_all(source.as_slice(), 0).unwrap();
        fs::write(&compressed, &original).unwrap();
        fs::remove_file(&path).unwrap();

        let error = SessionWriter::append_to_existing(compressed.clone())
            .err()
            .expect("resume must reject the newer transcript before restoring it");
        assert!(error.to_string().contains("upgrade DeepAnvil"), "{error}");
        assert!(!path.exists());
        assert_eq!(fs::read(compressed).unwrap(), original);
    });
}

#[test]
fn rename_refuses_a_later_schema_two_meta() {
    let root = tempfile::tempdir().unwrap();
    crate::history::with_test_deepanvil_home(root.path(), |_| {
        let path = write_session_with_later_schema_two_meta();
        let original = fs::read(&path).unwrap();
        let error = JsonlThreadStore::new()
            .rename_session("compat", "new title")
            .unwrap_err();
        assert!(error.to_string().contains("upgrade DeepAnvil"), "{error}");
        assert_eq!(fs::read(path).unwrap(), original);
    });
}

#[test]
fn export_refuses_a_later_schema_two_meta() {
    let root = tempfile::tempdir().unwrap();
    crate::history::with_test_deepanvil_home(root.path(), |_| {
        let path = write_session_with_later_schema_two_meta();
        let original = fs::read(&path).unwrap();
        let target = root.path().join("export.jsonl");
        let error = JsonlThreadStore::new()
            .export_session("compat", &target)
            .unwrap_err();
        assert!(error.to_string().contains("upgrade DeepAnvil"), "{error}");
        assert!(!target.exists());
        assert_eq!(fs::read(path).unwrap(), original);
    });
}

#[test]
fn an_unknown_record_type_reports_newer_version() {
    let root = tempfile::tempdir().unwrap();
    let path = write_compat_session(root.path(), SESSION_META, &format!("{UNKNOWN_RECORD}\n"));
    let scan = scan_session(&path).unwrap();
    assert_eq!(scan.health.as_str(), "newer_version");
    let issue = scan.health_issue.unwrap();
    assert_eq!(issue.code, "unknown_record_type");
    assert_eq!(issue.record_type.as_deref(), Some("future.thing"));
    let error = read_transcript(&path).unwrap_err().to_string();
    for text in ["newer version of DeepAnvil", "future.thing", "upgrade"] {
        assert!(error.contains(text), "{error}");
    }
}

#[test]
fn an_ignorable_unknown_record_is_skipped() {
    let root = tempfile::tempdir().unwrap();
    crate::history::with_test_deepanvil_home(root.path(), |_| {
        let path = write_compat_session(
            &sessions_dir(),
            SESSION_META,
            concat!(r#"{"type":"future.thing","ignorable":true,"x":1}"#, "\n"),
        );
        assert_eq!(
            scan_session(&path).unwrap().health,
            StoredSessionHealth::Healthy
        );
        let transcript = read_transcript(&path).unwrap();
        assert!(
            matches!(transcript.messages.as_slice(), [Message::User { content: before, .. }, Message::User { content: after, .. }]
            if before == "before compatibility marker" && after == "after compatibility marker")
        );
        let hits = JsonlThreadStore::new()
            .search_sessions("future.thing", false)
            .unwrap();
        assert!(hits.is_empty(), "{hits:?}");
    });
}

#[test]
fn a_transcript_with_only_skipped_records_is_not_healthy() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("compat.jsonl");
    for contents in [SKIPPABLE_RECORD, FIRST_MESSAGE, " \n", ""] {
        fs::write(&path, contents).unwrap();
        let scan = scan_session(&path).unwrap();
        assert_eq!(scan.health, StoredSessionHealth::Quarantined, "{contents}");
        assert_eq!(scan.health_issue.unwrap().code, "missing_session_meta");
    }

    fs::write(
        &path,
        format!("{SKIPPABLE_RECORD}\n").repeat(INDEX_BUDGET.records + 1),
    )
    .unwrap();
    let scan = scan_session(&path).unwrap();
    assert_eq!(scan.health, StoredSessionHealth::InspectionLimited);
    assert_eq!(scan.health_issue.unwrap().code, "inspection_budget");
}

#[test]
fn export_refuses_a_transcript_without_metadata() {
    let root = tempfile::tempdir().unwrap();
    crate::history::with_test_deepanvil_home(root.path(), |_| {
        let path = sessions_dir().join("compat.jsonl");
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        let original = format!("{SKIPPABLE_RECORD}\n\n");
        fs::write(&path, &original).unwrap();
        let store = JsonlThreadStore::new();
        let target = root.path().join("export.jsonl");
        let error = store.export_session("compat", &target).unwrap_err();
        assert!(
            error.to_string().contains("missing_session_meta"),
            "{error}"
        );
        assert!(!target.exists());

        let error = store
            .update_thread_metadata(
                "compat",
                super::types::ThreadMetadataPatch {
                    title: Some("new title".to_owned()),
                    ..Default::default()
                },
            )
            .unwrap_err();
        assert!(
            error.to_string().contains("missing_session_meta"),
            "{error}"
        );
        assert_eq!(fs::read_to_string(path).unwrap(), original);
    });
}

#[test]
fn only_boolean_true_marks_a_record_ignorable() {
    let root = tempfile::tempdir().unwrap();
    for flag in [r#""yes""#, "1"] {
        let path = write_compat_session(
            root.path(),
            SESSION_META,
            &format!("{{\"type\":\"future.thing\",\"ignorable\":{flag}}}\n"),
        );
        let scan = scan_session(&path).unwrap();
        assert_eq!(scan.health.as_str(), "newer_version", "ignorable: {flag}");
        assert_eq!(scan.health_issue.unwrap().code, "unknown_record_type");
    }
}

#[test]
fn a_repeated_ignorable_key_is_malformed() {
    let root = tempfile::tempdir().unwrap();
    let record = r#"{"type":"future.thing","ignorable":false,"ignorable":true}"#;
    let path = write_compat_session(root.path(), SESSION_META, &format!("{record}\n"));
    let scan = scan_session(&path).unwrap();
    assert_eq!(scan.health, StoredSessionHealth::Quarantined);
    assert_eq!(scan.health_issue.unwrap().code, "malformed_record");
    assert!(!super::reader::is_ignorable_search_line(record));
}

#[test]
fn a_repeated_key_in_a_newer_meta_is_malformed() {
    let root = tempfile::tempdir().unwrap();
    for meta in [
        SESSION_META.replace(
            r#""schema_version":1"#,
            r#""schema_version":2,"added":1,"added":2"#,
        ),
        r#"{"type":"session.meta","schema_version":2,"metadata":{},"metadata":[]}"#.to_owned(),
    ] {
        let path = write_compat_session(root.path(), &meta, "");
        let scan = scan_session(&path).unwrap();
        assert_eq!(scan.health, StoredSessionHealth::Quarantined);
        assert_eq!(scan.health_issue.unwrap().code, "malformed_record");
    }
}

#[test]
fn a_newer_schema_version_reports_newer_version() {
    let root = tempfile::tempdir().unwrap();
    let meta = SESSION_META.replace(r#""schema_version":1"#, r#""schema_version":2"#);
    let path = write_compat_session(root.path(), &meta, "");
    let scan = scan_session(&path).unwrap();
    assert_eq!(scan.health.as_str(), "newer_version");
    assert_eq!(scan.health_issue.unwrap().code, "newer_schema_version");

    let changed_shape = r#"{"type":"session.meta","schema_version":2,"metadata":{}}"#;
    let path = write_compat_session(root.path(), changed_shape, "");
    assert_eq!(
        scan_session(&path).unwrap().health.as_str(),
        "newer_version"
    );

    let duplicated_version = SESSION_META.replace(
        r#""schema_version":1"#,
        r#""schema_version":1,"schema_version":2"#,
    );
    let path = write_compat_session(root.path(), &duplicated_version, "");
    let scan = scan_session(&path).unwrap();
    assert_eq!(scan.health, StoredSessionHealth::Quarantined);
    assert_eq!(scan.health_issue.unwrap().code, "malformed_record");
}

#[test]
fn newer_schema_metadata_remains_visible_in_project_listings() {
    let root = tempfile::tempdir().unwrap();
    let meta = format!(
        "{},\"parent_id\":\"parent-thread\"}}",
        SESSION_META
            .replace(r#""schema_version":1"#, r#""schema_version":2"#)
            .trim_end_matches('}')
    );
    crate::history::with_test_deepanvil_home(root.path(), |_| {
        let path = write_compat_session(&sessions_dir(), &meta, "");
        let page = crate::history::list_session_page_in_cwd(0, 20, "/workspace").unwrap();
        let summary = page
            .sessions
            .iter()
            .find(|summary| summary.path == path)
            .expect("session stays in its project");
        assert_eq!(summary.health.as_str(), "newer_version");
        assert_eq!(summary.parent_id.as_deref(), Some("parent-thread"));
        assert!(summary.is_child_thread());
    });
}

#[test]
fn session_meta_accepts_unknown_fields() {
    let root = tempfile::tempdir().unwrap();
    let meta = format!(
        "{},\"added_later\":true}}",
        SESSION_META.trim_end_matches('}')
    );
    crate::history::with_test_deepanvil_home(root.path(), |_| {
        let path = write_compat_session(&sessions_dir(), &meta, "");
        assert_eq!(
            scan_session(&path).unwrap().health,
            StoredSessionHealth::Healthy
        );

        let store = JsonlThreadStore::new();
        store.rename_session("compat", "renamed").unwrap();
        let export = root.path().join("portable.jsonl");
        store.export_session("compat", &export).unwrap();
        for transcript in [path, export] {
            let bytes = fs::read(transcript).unwrap();
            let meta: serde_json::Value =
                serde_json::from_slice(bytes.split(|byte| *byte == b'\n').next().unwrap()).unwrap();
            assert_eq!(meta["added_later"], true);
            assert_eq!(meta["title"], "renamed");
        }
    });
}

#[test]
fn a_known_type_with_bad_fields_still_quarantines() {
    let root = tempfile::tempdir().unwrap();
    for record in [
        r#"{"type":"conversation.message","message":42,"ignorable":true}"#,
        r#"{"type":"session.record_with_assets","ignorable":true}"#,
    ] {
        let path = write_compat_session(root.path(), SESSION_META, &format!("{record}\n"));
        let scan = scan_session(&path).unwrap();
        assert_eq!(scan.health, StoredSessionHealth::Quarantined);
        assert_eq!(
            scan.health_issue.unwrap().code,
            if record.contains("with_assets") {
                "invalid_image_asset"
            } else {
                "malformed_record"
            }
        );
    }
}

#[test]
fn the_first_problem_in_the_file_decides_its_health() {
    let root = tempfile::tempdir().unwrap();
    let path = write_compat_session(root.path(), SESSION_META, &format!("{UNKNOWN_RECORD}\n"));
    let mut file = OpenOptions::new().append(true).open(&path).unwrap();
    file.write_all(br#"{"type":"conversation.message","message":{"role":"user""#)
        .unwrap();
    assert_eq!(
        scan_session(&path).unwrap().health.as_str(),
        "newer_version"
    );

    let path = write_compat_session(
        root.path(),
        SESSION_META,
        &format!("not JSON\n{UNKNOWN_RECORD}\n"),
    );
    assert_eq!(
        scan_session(&path).unwrap().health,
        StoredSessionHealth::Quarantined
    );
}

#[test]
fn listing_reports_newer_version() {
    let root = tempfile::tempdir().unwrap();
    crate::history::with_test_deepanvil_home(root.path(), |_| {
        let path = write_compat_session(
            &sessions_dir(),
            SESSION_META,
            &format!("{UNKNOWN_RECORD}\n"),
        );
        let store = JsonlThreadStore::new();
        let sessions = store
            .list_sessions_with_archived(usize::MAX, false)
            .unwrap();
        let summary = sessions
            .iter()
            .find(|summary| summary.path == path)
            .unwrap();
        assert_eq!(
            serde_json::to_value(summary).unwrap()["health"],
            "newer_version"
        );

        let page = store
            .search_threads(
                "compatibility marker",
                None,
                20,
                false,
                ThreadSortKey::UpdatedAt,
                SortDirection::Desc,
            )
            .unwrap();
        assert!(page.data.is_empty());
        assert!(
            page.diagnostics
                .iter()
                .any(
                    |diagnostic| diagnostic.storage_identity == summary.storage_identity
                        && diagnostic.health.as_str() == "newer_version"
                )
        );

        let target = root.path().join("export.jsonl");
        let error = store
            .export_session(&summary.storage_identity, &target)
            .unwrap_err();
        assert!(error.to_string().contains("upgrade DeepAnvil"));
        assert!(!target.exists());
    });
}

#[test]
fn resume_of_a_newer_session_is_refused_with_the_upgrade_message() {
    let root = tempfile::tempdir().unwrap();
    crate::history::with_test_deepanvil_home(root.path(), |_| {
        let path = write_compat_session(
            &sessions_dir(),
            SESSION_META,
            &format!("{UNKNOWN_RECORD}\n"),
        );
        let before = fs::read(&path).unwrap();
        let store = JsonlThreadStore::new();
        for error in [
            store.load_session("compat").unwrap_err(),
            store.rename_session("compat", "new title").unwrap_err(),
        ] {
            assert!(error.to_string().contains("upgrade DeepAnvil"), "{error}");
        }
        assert_eq!(fs::read(path).unwrap(), before);
    });
}

#[test]
fn a_rewrite_keeps_an_ignorable_line_in_place() {
    const SKIPPED_LINE: &str =
        " \t{ \"x\": [1,  2], \"ignorable\": true, \"type\": \"future.thing\" } \t\r\n";
    for compressed in [false, true] {
        let root = tempfile::tempdir().unwrap();
        crate::history::with_test_deepanvil_home(root.path(), |_| {
            let path = write_compat_session(&sessions_dir(), SESSION_META, SKIPPED_LINE);
            let store = JsonlThreadStore::new();
            let path = if compressed {
                store.compress_session("compat").unwrap()
            } else {
                path
            };
            assert_eq!(store.rename_session("compat", "renamed").unwrap(), path);

            let bytes = fs::read(&path).unwrap();
            let rewritten = if compressed {
                zstd::stream::decode_all(bytes.as_slice()).unwrap()
            } else {
                bytes
            };
            let export = root.path().join("portable.jsonl");
            store.export_session("compat", &export).unwrap();
            for bytes in [rewritten, fs::read(export).unwrap()] {
                let lines = bytes
                    .split_inclusive(|byte| *byte == b'\n')
                    .collect::<Vec<_>>();
                assert_eq!(lines.len(), 4);
                assert_eq!(lines[2], SKIPPED_LINE.as_bytes());
                assert_eq!(
                    serde_json::from_slice::<serde_json::Value>(lines[0]).unwrap()["title"],
                    "renamed"
                );
                for (index, expected) in [(1, FIRST_MESSAGE), (3, SECOND_MESSAGE)] {
                    let actual = serde_json::from_slice::<serde_json::Value>(lines[index]).unwrap();
                    let expected = serde_json::from_str::<serde_json::Value>(expected).unwrap();
                    assert_eq!(actual["message"]["content"], expected["message"]["content"]);
                }
            }
        });
    }
}

fn image_message(size: usize) -> Message {
    Message::user_with_images(
        "inspect image".into(),
        vec![ImageInput {
            source: ImageSource::Base64 {
                media_type: "image/png".into(),
                data: base64::engine::general_purpose::STANDARD.encode(vec![23; size]),
            },
            detail: ImageDetail::High,
        }],
    )
}

#[test]
fn previews_keep_user_image_placeholders_without_reading_assets() {
    crate::history::with_redirected_deepanvil_home("preview-image-placeholder", |home| {
        let mut writer = SessionWriter::start(home, "mock", None, "image").unwrap();
        writer.enter_turn(TurnId::new());
        writer.append_message(&image_message(4096)).unwrap();
        fs::remove_dir_all(assets::directory(writer.path())).unwrap();

        let preview = super::writer::read_transcript_preview(writer.path(), 64 * 1024 * 1024)
            .unwrap()
            .expect("the transcript fits in the preview budget");
        let [
            Message::User {
                content, images, ..
            },
        ] = preview.messages.as_slice()
        else {
            panic!("expected the original user message");
        };
        assert_eq!(content, "inspect image");
        assert!(matches!(
            images.as_slice(),
            [ImageInput { source: ImageSource::Base64 { media_type, data }, .. }]
                if media_type == "image/png" && data.is_empty()
        ));
    });
}

#[test]
fn large_image_is_stored_once_and_round_trips_through_resume() {
    crate::history::with_redirected_deepanvil_home("asset-round-trip", |home| {
        let mut writer = SessionWriter::start(home, "mock", None, "image").unwrap();
        writer.enter_turn(TurnId::new());
        let message = image_message(5 * 1024 * 1024);
        for _ in 0..3 {
            writer.append_message(&message).unwrap();
        }
        let root = assets::directory(writer.path());
        assert_eq!(fs::read_dir(&root).unwrap().count(), 1);
        assert!(fs::metadata(writer.path()).unwrap().len() < 8 * 1024);
        let raw = fs::read_to_string(writer.path()).unwrap();
        assert!(raw.contains("session.record_with_assets"));
        assert!(raw.contains("\"sha256\""));
        let transcript = read_transcript(writer.path()).unwrap();
        assert_eq!(transcript.messages.len(), 3);
        for restored in transcript.messages {
            let Message::User { images, .. } = restored else {
                panic!("user image");
            };
            let ImageSource::Base64 { data, .. } = &images[0].source else {
                panic!("hydrated");
            };
            assert_eq!(
                base64::engine::general_purpose::STANDARD
                    .decode(data)
                    .unwrap(),
                vec![23; 5 * 1024 * 1024]
            );
        }
        let mut resumed = SessionWriter::append_to_existing(writer.path().to_path_buf()).unwrap();
        resumed.enter_turn(TurnId::new());
        resumed
            .append_message(&Message::user("next".into()))
            .unwrap();
        assert_eq!(read_transcript(resumed.path()).unwrap().messages.len(), 4);
    });
}

#[test]
fn asset_codec_preserves_surface_payload_and_rejects_corruption() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("surface.jsonl");
    let data = base64::engine::general_purpose::STANDARD.encode([1u8, 2, 3, 4]);
    let source = serde_json::json!({
        "Base64": { "media_type": "image/png", "data": data, "digest": [7, 8, 9] }
    });
    let original = serde_json::json!({
        "events": [
            { "request": { "source": source.clone() }},
            { "admitted": { "source": source }},
        ]
    });
    let stored = assets::externalize(&path, original.clone()).unwrap();
    assert_eq!(fs::read_dir(assets::directory(&path)).unwrap().count(), 1);
    assert_eq!(
        assets::hydrate(&path, stored.clone(), HydrateImages::All).unwrap(),
        original
    );
    let mut malicious = stored.clone();
    malicious["assets"][0]["sha256"] = serde_json::json!("../../outside");
    for images in [
        HydrateImages::All,
        HydrateImages::NotToolMessages,
        HydrateImages::None,
    ] {
        assert!(assets::hydrate(&path, malicious.clone(), images).is_err());
    }
    let mut malicious = stored.clone();
    malicious["assets"][0]["pointer"] = serde_json::json!("/events/1");
    for images in [
        HydrateImages::All,
        HydrateImages::NotToolMessages,
        HydrateImages::None,
    ] {
        assert!(assets::hydrate(&path, malicious.clone(), images).is_err());
    }
    let blob = fs::read_dir(assets::directory(&path))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    fs::write(&blob, [9u8; 4]).unwrap();
    assert!(assets::hydrate(&path, stored.clone(), HydrateImages::All).is_err());
    // Catalog reads never allocate or fetch image data.
    assert!(assets::hydrate(&path, stored.clone(), HydrateImages::None).is_ok());
    fs::remove_file(blob).unwrap();
    assert!(assets::hydrate(&path, stored, HydrateImages::All).is_err());
}

#[test]
fn hydration_skips_tool_images_using_the_nearest_role() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("roles.jsonl");
    let source =
        |data| serde_json::json!({"type": "base64", "media_type": "image/png", "data": data});
    let tool = source(
        "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=",
    );
    let user = source(
        "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR4nGNg1LD5DwAB+AFlawEwEQAAAABJRU5ErkJggg==",
    );
    let original = serde_json::json!({
        "role": "tool",
        "message": {"images": [{"source": tool.clone()}]},
        "messages": [
            {"role": "user", "images": [{"source": user.clone()}]},
            {"role": "tool", "images": [{"source": tool}]},
        ]
    });
    let stored = assets::externalize(&path, original.clone()).unwrap();
    let digest = stored["assets"]
        .as_array()
        .unwrap()
        .iter()
        .find(|asset| asset["pointer"] == "/message/images/0/source/data")
        .unwrap()["sha256"]
        .as_str()
        .unwrap();
    let blob = assets::directory(&path).join(digest);
    fs::remove_file(blob).unwrap();
    let hydrated = assets::hydrate(&path, stored, HydrateImages::NotToolMessages).unwrap();
    assert_eq!(hydrated["message"]["images"][0]["source"]["data"], "");
    assert_eq!(hydrated["messages"][1]["images"][0]["source"]["data"], "");
    assert_eq!(hydrated["messages"][0]["images"][0]["source"], user);
}

#[test]
fn an_externalized_asset_records_the_sha256_of_its_bytes() {
    // The SHA-256 of "abc", the digest a stored record names its blob by.
    const ABC_SHA256: &str = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("digest.jsonl");
    let original = serde_json::json!({
        "images": [{
            "type": "base64",
            "media_type": "image/png",
            "data": base64::engine::general_purpose::STANDARD.encode(b"abc"),
        }]
    });
    let stored = assets::externalize(&path, original.clone()).unwrap();
    assert_eq!(stored["assets"][0]["sha256"], ABC_SHA256);
    assert_eq!(stored["assets"][0]["bytes"], 3);
    // The blob is filed under that digest, and reading it back passes the
    // digest check.
    assert_eq!(
        fs::read(assets::directory(&path).join(ABC_SHA256)).unwrap(),
        b"abc"
    );
    assert_eq!(
        assets::hydrate(&path, stored, HydrateImages::All).unwrap(),
        original
    );
}

#[test]
fn missing_asset_prevents_append_without_changing_transcript() {
    crate::history::with_redirected_deepanvil_home("asset-missing", |home| {
        let mut writer = SessionWriter::start(home, "mock", None, "missing image").unwrap();
        writer.enter_turn(TurnId::new());
        writer.append_message(&image_message(1024)).unwrap();
        let before = fs::read(writer.path()).unwrap();
        assets::remove_directory(writer.path()).unwrap();
        assert!(SessionWriter::append_to_existing(writer.path().to_path_buf()).is_err());
        assert_eq!(fs::read(writer.path()).unwrap(), before);
    });
}

#[test]
fn reading_session_meta_does_not_hydrate_later_images() {
    crate::history::with_redirected_deepanvil_home("asset-meta", |home| {
        let mut writer = SessionWriter::start(home, "mock", None, "metadata only").unwrap();
        writer.enter_turn(TurnId::new());
        writer.append_message(&image_message(1024)).unwrap();
        assets::remove_directory(writer.path()).unwrap();
        assert_eq!(
            read_session_meta(writer.path()).unwrap().title,
            "metadata only"
        );
        assert!(read_transcript(writer.path()).is_err());
    });
}

#[test]
fn legacy_inline_images_remain_readable() {
    crate::history::with_redirected_deepanvil_home("asset-legacy", |home| {
        let writer = SessionWriter::start(home, "mock", None, "legacy").unwrap();
        let record = SessionRecord::Message {
            id: None,
            turn_id: None,
            message: StoredMessage::from(&image_message(2 * 1024 * 1024)),
        };
        let mut file = OpenOptions::new().append(true).open(writer.path()).unwrap();
        write_record_line(&mut file, &record).unwrap();
        assert!(!assets::directory(writer.path()).exists());
        assert_eq!(read_transcript(writer.path()).unwrap().messages.len(), 1);
        assert!(SessionWriter::append_to_existing(writer.path().to_path_buf()).is_ok());
    });
}

#[test]
fn spill_files_are_removed_with_their_session() {
    crate::history::with_redirected_deepanvil_home("spill-lifecycle", |home| {
        let writer = SessionWriter::start(home, "mock", None, "spill").unwrap();
        let id = writer.session_id().unwrap();
        let spill = home.join("session-results").join(&id).join("spill");
        fs::create_dir_all(&spill).unwrap();
        fs::write(spill.join("call.txt"), "result").unwrap();
        drop(writer);
        JsonlThreadStore::new().delete_session(&id).unwrap();
        assert!(!spill.exists());
    });
}

#[cfg(unix)]
#[test]
fn a_linked_home_saves_results_and_deletes_them_with_their_session() {
    let root = tempfile::tempdir().unwrap();
    let account = root.path().join("disk/account");
    fs::create_dir_all(account.join("home")).unwrap();
    let linked_account = root.path().join("account");
    std::os::unix::fs::symlink(&account, &linked_account).unwrap();
    let linked_home = root.path().join("linked-home");
    std::os::unix::fs::symlink(account.join("home"), &linked_home).unwrap();
    for home in [linked_account.join("home"), linked_home] {
        crate::history::with_test_deepanvil_home(&home, |home| {
            let store = JsonlThreadStore::new();
            for archive_first in [false, true] {
                let writer = SessionWriter::start(home, "mock", None, "linked home").unwrap();
                let id = writer.session_id().unwrap();
                drop(writer);
                let result = super::spill::directory(&id).unwrap().join("call.txt");
                deepanvil_platform::fs::write_confined_private(&result, b"saved result").unwrap();
                assert!(result.exists());
                if archive_first {
                    store.archive_session(&id).unwrap();
                }
                store.delete_session(&id).unwrap();
