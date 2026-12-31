use luggage_application::{MemoryExtractor, SessionRecognitionError, SessionRecognizer};
use luggage_domain::SourceType;
use luggage_session::Session;

#[test]
fn extracts_omp_messages_and_ignores_other_roles_and_records() {
    let title = "{\"type\":\"title\",\"title\":\"old\"}\n";
    let body = concat!(
        "{\"type\":\"session\",\"version\":3,\"id\":\"abc\"}\n",
        "{\"type\":\"message\",\"message\":{\"role\":\"user\",\"content\":\"hello\"}}\n",
        r#"{"type":"message","message":{"role":"assistant","content":[{"type":"thinking","thinking":"do not index"},{"type":"text","text":"first"},{"type":"toolCall","args":{"broken":"\ud83d"}},{"type":"text","text":"second \ud83d\ude00 \ud83d\nlast"}]}}"#,
        "\n",
        "{\"type\":\"message\",\"message\":{\"role\":\"toolResult\",\"content\":\"tool output\"}}\n",
        "{\"type\":\"message\",\"message\":{\"role\":\"developer\",\"content\":\"developer\"}}\n",
        "{\"type\":\"message\",\"message\":{\"role\":\"user\",\"synthetic\":true,\"content\":\"synthetic\"}}\n",
        "{\"type\":\"message\",\"message\":{\"role\":\"user\",\"content\":\"  \\n\"}}\n",
        "{\"type\":\"user\",\"message\":{\"role\":\"user\",\"content\":\"not omp\"}}\n",
    );
    let recognized = Session.recognize(&format!("{title}{body}")).unwrap();
    assert_eq!(recognized.key.as_str(), "omp:abc");
    assert_eq!(recognized.head_len, title.len());
    assert_eq!(Session.recognize(body).unwrap().key, recognized.key);
    let memories = Session.extract(body, SourceType::Session, &recognized.key);
    let texts = memories.iter().map(|m| m.text.as_ref()).collect::<Vec<_>>();
    assert_eq!(texts, ["hello", "first\n\nsecond 😀 �\nlast"]);
    assert!(matches!(memories[0].text, std::borrow::Cow::Borrowed(_)));
    assert!(memories.iter().all(|memory| memory.heading.is_none()));
}

#[test]
fn recognizes_claude_identity_from_first_message_and_indexes_only_text() {
    let first = concat!(
        "{\"type\":\"mode\",\"sessionId\":\"parent\"}\n",
        "{\"type\":\"user\",\"sessionId\":\"parent\",\"agentId\":\"agent\",\"isSidechain\":true,\"message\":{\"role\":\"user\",\"content\":[{\"type\":\"tool_result\",\"content\":\"secret\"},{\"type\":\"text\",\"text\":\"prompt\"}]}}\n",
    );
    let extension = concat!(
        "{\"type\":\"assistant\",\"sessionId\":\"parent\",\"agentId\":\"agent\",\"message\":{\"role\":\"assistant\",\"content\":\"answer\"}}\n",
        "{\"type\":\"user\",\"sessionId\":\"parent\",\"agentId\":\"agent\",\"isMeta\":true,\"message\":{\"role\":\"user\",\"content\":\"meta\"}}\n",
        "{\"type\":\"user\",\"sessionId\":\"parent\",\"agentId\":\"agent\",\"isCompactSummary\":true,\"message\":{\"role\":\"user\",\"content\":\"summary\"}}\n",
        "{\"type\":\"assistant\",\"sessionId\":\"parent\",\"agentId\":\"agent\",\"message\":{\"role\":\"assistant\",\"model\":\"<synthetic>\",\"content\":\"synthetic\"}}\n",
        "{\"type\":\"api-request-blob\",\"message\":{\"role\":\"user\",\"content\":\"not a message\"}}\n",
    );
    let combined = format!("{first}{extension}");
    let before = Session.recognize(first).unwrap();
    assert_eq!(before.key.as_str(), "claude-code:parent:agent");
    assert_eq!(Session.recognize(&combined).unwrap(), before);
    assert_eq!(before.head_len, 0);
    let memories = Session.extract(extension, SourceType::Session, &before.key);
    assert_eq!(
        memories.iter().map(|m| m.text.as_ref()).collect::<Vec<_>>(),
        ["answer"]
    );
    assert_eq!(
        Session.extract(&combined, SourceType::Session, &before.key)[0].text,
        "prompt"
    );
    let main = first.replace("\"isSidechain\":true,", "");
    assert_eq!(
        Session.recognize(&main).unwrap().key.as_str(),
        "claude-code:parent"
    );
}

#[test]
fn ignored_property_names_and_tool_data_can_have_lone_surrogates() {
    let source = concat!(
        r#"{"type":"session","version":3,"id":"a","\ud800":{}}"#,
        "\n",
        r#"{"type":"message","message":{"role":"user","content":[{"type":"text","text":"kept","\udc00":null},{"type":"toolCall","args":{"\ud800":"\udfff"}}],"\ud800":23}}"#,
        "\n",
    );
    let session = Session.recognize(source).unwrap();
    let memories = Session.extract(source, SourceType::Session, &session.key);
    assert_eq!(
        memories.iter().map(|m| m.text.as_ref()).collect::<Vec<_>>(),
        ["kept"]
    );
}

#[test]
fn refuses_duplicate_text_block_members() {
    for block in [
        r#"{"type":"text","text":"a","text":"b"}"#,
        r#"{"type":"text","text":"a","type":"text"}"#,
    ] {
        let source = format!(
            "{{\"type\":\"user\",\"sessionId\":\"a\",\"message\":{{\"role\":\"user\",\"content\":[{block}]}}}}\n"
        );
        assert_eq!(
            Session.recognize(&source),
            Err(SessionRecognitionError::UnsupportedFormat),
            "{block}"
        );
    }
}

#[test]
fn ignores_non_object_and_unknown_blocks_beside_text() {
    let source = concat!(
        r#"{"type":"user","sessionId":"a","message":{"role":"user","content":[0,null,{"type":"future"},{"type":"text","text":"kept"}]}}"#,
        "\n",
    );
    let session = Session.recognize(source).unwrap();
    let memories = Session.extract(source, SourceType::Session, &session.key);
    assert_eq!(
        memories.iter().map(|m| m.text.as_ref()).collect::<Vec<_>>(),
        ["kept"]
    );
}

#[test]
fn refuses_a_colon_in_a_claude_session_id() {
    let source = "{\"type\":\"user\",\"sessionId\":\"a:b\",\"message\":{\"role\":\"user\",\"content\":\"message\"}}\n";
    assert_eq!(
        Session.recognize(source),
        Err(SessionRecognitionError::UnsupportedFormat)
    );
}

#[test]
fn refuses_incomplete_ambiguous_and_malformed_sessions() {
    use SessionRecognitionError::{IncompleteRecord, UnsupportedFormat};
    let omp = "{\"type\":\"session\",\"version\":3,\"id\":\"a\"}\n";
    let claude = "{\"type\":\"user\",\"sessionId\":\"a\",\"message\":{\"role\":\"user\",\"content\":\"message\"}}\n";
    assert_eq!(Session.recognize(claude.trim_end()), Err(IncompleteRecord));
    for input in [
        "".into(),
        "\n".into(),
        "[]\n".into(),
        "{}\n".into(),
        "{\"type\":\"other\",\"sessionId\":\"a\"}\n".into(),
        format!("{omp}{omp}"),
        format!("{omp}\n"),
        omp.replace("3", "2"),
        omp.replace("\"a\"", "\"\""),
        omp.replace("\"version\":3,", ""),
        omp.replace(",\"id\":\"a\"", ""),
        "{\"type\":\"title\",\"title\":\"only\"}\n".into(),
        claude.replace("\"type\":\"user\"", "\"type\":42"),
        claude.replace("\"content\":\"message\"", "\"content\":\"message\","),
        claude.replace(
            ",\"message\":{\"role\":\"user\",\"content\":\"message\"}",
            "",
        ),
        claude.replace("{\"role\":\"user\",\"content\":\"message\"}", "42"),
        claude.replace("\"role\":\"user\",", ""),
        claude.replace(",\"content\":\"message\"", ""),
        claude.replace("\"role\":\"user\"", "\"role\":\"assistant\""),
        claude.replace("\"sessionId\":\"a\",", ""),
        format!("{claude}{{\"type\":\"anything\",\"sessionId\":\"b\"}}\n"),
        format!("{claude}{{\"type\":\"anything\",\"sessionId\":null}}\n"),
        claude.replace("\"message\"}}", "[]}}").replace("[]", "{}"),
        claude.replace(
            "\"content\":\"message\"",
            "\"content\":[{\"type\":\"text\",\"text\":42}]",
        ),
        format!(
            "{omp}{{\"type\":\"message\",\"message\":{{\"role\":\"assistant\",\"content\":4}}}}\n"
        ),
        claude.replace(
            "\"content\":\"message\"",
            "\"content\":[{\"type\":\"text\"}]",
        ),
        claude.replace(
            "\"sessionId\":\"a\",",
            "\"sessionId\":\"a\",\"isSidechain\":true,",
        ),
        format!(
            "{}{}",
            claude.replace(
                "\"sessionId\":\"a\",",
                "\"sessionId\":\"a\",\"isSidechain\":true,\"agentId\":\"x\","
            ),
            claude.replace(
                "\"sessionId\":\"a\",",
                "\"sessionId\":\"a\",\"agentId\":\"y\","
            )
        ),
        omp.replace("\"a\"", &format!("\"{}\"", "x".repeat(1021))),
        claude.replace("\"a\"", &format!("\"{}\"", "x".repeat(1013))),
        omp.replace("\"a\"", r#""a\u0001""#),
        claude.replace("\"a\"", r#""a\u0001""#),
        format!(
            "{}{claude}",
            claude.replace(
                "\"sessionId\":\"a\",",
                "\"sessionId\":\"a\",\"agentId\":\"x\",\"isSidechain\":true,"
            )
        ),
    ] {
        assert_eq!(
            Session.recognize(&input),
            Err(UnsupportedFormat),
            "{input:?}"
        );
    }
}
