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
fn claude_main_key_survives_a_later_sidechain_marker() {
    let first = "{\"type\":\"user\",\"sessionId\":\"p\",\"isSidechain\":false,\"message\":{\"role\":\"user\",\"content\":\"first\"}}\n";
    let next = "{\"type\":\"assistant\",\"sessionId\":\"p\",\"isSidechain\":true,\"agentId\":\"a\",\"message\":{\"role\":\"assistant\",\"content\":\"next\"}}\n";
    let recognized = Session.recognize(first).unwrap();
    assert_eq!(recognized.key.as_str(), "claude-code:p");
    let memories = Session.extract(first, SourceType::Session, &recognized.key);
    assert_eq!(
        memories.iter().map(|m| m.text.as_ref()).collect::<Vec<_>>(),
        ["first"]
    );
    assert_eq!(Session.recognize(&format!("{first}{next}")), Ok(recognized));
}

#[test]
fn extracts_claude_message_with_false_meta_flag() {
    let source = "{\"type\":\"user\",\"sessionId\":\"p\",\"isMeta\":false,\"message\":{\"role\":\"user\",\"content\":\"prompt\"}}\n";
    let recognized = Session.recognize(source).unwrap();
    let memories = Session.extract(source, SourceType::Session, &recognized.key);
    assert_eq!(
        memories.iter().map(|m| m.text.as_ref()).collect::<Vec<_>>(),
        ["prompt"]
    );
}

#[test]
fn extracts_only_well_formed_human_queued_prompts_in_order() {
    let user = "{\"type\":\"user\",\"sessionId\":\"p\",\"message\":{\"role\":\"user\",\"content\":\"first\"}}\n";
    let assistant = "{\"type\":\"assistant\",\"sessionId\":\"p\",\"message\":{\"role\":\"assistant\",\"content\":\"last\"}}\n";
    let attachment = |body: &str, flags: &str| {
        format!("{{\"type\":\"attachment\",\"sessionId\":\"p\",\"attachment\":{body}{flags}}}\n")
    };
    let queued = |prompt: &str| {
        format!(
            r#"{{"type":"queued_command","commandMode":"prompt","origin":{{"kind":"human"}},"prompt":{prompt}}}"#
        )
    };
    let mut source = attachment(
        &queued(r#""typed while working""#),
        r#","isSidechain":true,"agentId":"a""#,
    );
    assert_eq!(
        Session.recognize(&source),
        Err(SessionRecognitionError::UnsupportedFormat)
    );
    source.push_str(user);
    source.push_str(&attachment(&queued(r#""queued string""#), ""));
    source.push_str(&attachment(
        &queued(r#"[{"type":"text","text":"block \ud800"},{"type":"tool_result","content":"ignored"},{"type":"text","text":"text"}]"#),
        "",
    ));

    let hidden = queued(r#""not a memory""#);
    for origin in ["peer", "task-notification", "unclassified"] {
        source.push_str(&attachment(&hidden.replace("human", origin), ""));
    }
    for body in [
        hidden.replace(r#""origin":{"kind":"human"},"#, ""),
        hidden.replace(r#""origin":{"kind":"human"}"#, r#""origin":"human""#),
        hidden.replace(r#""kind":"human""#, r#""kind":7"#),
        hidden.replace(r#""commandMode":"prompt","#, ""),
        hidden.replace(r#""commandMode":"prompt""#, r#""commandMode":7"#),
        hidden.replace(r#""commandMode":"prompt""#, r#""commandMode":"command""#),
        hidden.replace(r#""type":"queued_command","#, ""),
        hidden.replace(r#""type":"queued_command""#, r#""type":7"#),
        hidden.replace(r#""type":"queued_command""#, r#""type":"other""#),
        hidden.replace(r#","prompt":"not a memory""#, ""),
        hidden.replacen('{', r#"{"isMeta":true,"#, 1),
        queued("7"),
        queued(r#"[{"type":"text"}]"#),
        queued(r#"[{"type":"text","text":7}]"#),
        queued(r#""  \t""#),
        "null".into(),
        "7".into(),
        "[]".into(),
        "{}".into(),
    ] {
        source.push_str(&attachment(&body, ""));
    }
    source.push_str("{\"type\":\"attachment\",\"sessionId\":\"p\"}\n");
    source.push_str(&attachment(&hidden, r#","attachment":null"#));
    for flag in ["isMeta", "isCompactSummary", "synthetic"] {
        source.push_str(&attachment(&hidden, &format!(",\"{flag}\":true")));
    }
    source.push_str(assistant);

    let recognized = Session.recognize(&source).unwrap();
    assert_eq!(recognized.key.as_str(), "claude-code:p");
    let memories = Session.extract(&source, SourceType::Session, &recognized.key);
    assert_eq!(
        memories.iter().map(|m| m.text.as_ref()).collect::<Vec<_>>(),
        [
            "typed while working",
            "first",
            "queued string",
            "block �\n\ntext",
            "last"
        ]
    );
    source.push_str(&attachment(&hidden, "").replace(r#""sessionId":"p""#, r#""sessionId":"q""#));
    assert_eq!(
        Session.recognize(&source),
        Err(SessionRecognitionError::UnsupportedFormat)
    );
}

#[test]
fn skips_claude_user_task_notifications_but_keeps_other_origins() {
    for (origin, expected) in [
        (r#","origin":{"kind":"task-notification"}"#, &[][..]),
        (r#","origin":{"kind":"human"}"#, &["prompt"][..]),
        ("", &["prompt"][..]),
        (r#","origin":"task-notification""#, &["prompt"][..]),
    ] {
        let source = format!(
            "{{\"type\":\"user\",\"sessionId\":\"p\",\"message\":{{\"role\":\"user\",\"content\":\"prompt\"}}{origin}}}\n"
        );
        let recognized = Session.recognize(&source).unwrap();
        let memories = Session.extract(&source, SourceType::Session, &recognized.key);
        assert_eq!(
            memories.iter().map(|m| m.text.as_ref()).collect::<Vec<_>>(),
            expected,
            "{origin}"
        );
    }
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
fn repairs_a_lone_low_surrogate_without_interpreting_an_escaped_backslash() {
    let source = concat!(
        r#"{"type":"user","sessionId":"a","message":{"role":"user","content":"\udc00 \\ud83d"}}"#,
        "\n",
    );
    let session = Session.recognize(source).unwrap();
    let memories = Session.extract(source, SourceType::Session, &session.key);
    assert_eq!(
        memories.iter().map(|m| m.text.as_ref()).collect::<Vec<_>>(),
        [r"� \ud83d"]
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
    let omp_message =
        "{\"type\":\"message\",\"message\":{\"role\":\"user\",\"content\":\"message\"}}\n";
    let claude = "{\"type\":\"user\",\"sessionId\":\"a\",\"message\":{\"role\":\"user\",\"content\":\"message\"}}\n";
    let cut = |message: &'static str| message.split_once("\"content\":").unwrap().0;
    for input in [
        claude.trim_end().into(),
        format!("{omp}{}", omp_message.trim_end()),
        format!("{claude}{}", cut(claude)),
        format!("{omp}{omp_message}{}", cut(omp_message)),
    ] {
        assert_eq!(Session.recognize(&input), Err(IncompleteRecord), "{input}");
    }
    for input in [
        "{\"x\":1}\n{\"x\":2}".into(),
        omp.trim_end().into(),
        cut(claude).into(),
        format!("{omp}{}", cut(omp_message)),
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
        format!("{claude}{}", claude.replace("\"sessionId\":\"a\",", "")),
        claude.replace("\"sessionId\":\"a\"", "\"sessionId\":\"\""),
        // Positional Record fields: kind, id, version, session ID, agent ID,
        // sidechain, message, meta, compact summary, synthetic.
        format!("{omp}[\"other\",null,null,null,null,null,null,null,null,null]\n"),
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
