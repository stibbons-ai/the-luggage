use serde_json::{Value, json};

use crate::support::{Fixture, assert_attributed, foreground_failures};

const OMP: &str = "{\"type\":\"session\",\"version\":3,\"id\":\"private-session\"}\n";
const OMP_TITLE: &str = "{\"type\":\"title\",\"title\":\"synthetic\"}\n";
const OMP_FIRST: &str =
    "{\"type\":\"message\",\"message\":{\"role\":\"user\",\"content\":\"private-original\"}}\n";
const OMP_NEXT: &str = "{\"type\":\"message\",\"message\":{\"role\":\"assistant\",\"content\":\"private-extension\"}}\n";

#[test]
fn session_refusals_are_not_applied_and_attribute_the_caller_index() {
    let fixture = Fixture::new();
    let server = fixture.start();
    let session = |content: String| json!({"type":"session", "content":content});
    let submit = |id, sources| {
        server.tool(
            "luggage_ingest",
            json!({"request_id": id, "sources": sources}),
        )["result"]
            .clone()
    };
    let initial = format!("{OMP}{OMP_FIRST}");
    let accepted = submit("seed", vec![session(initial.clone())]);
    assert_eq!(
        accepted["structuredContent"]["sources"][0]["key"], "omp:private-session",
        "{accepted}"
    );
    let note = || json!({"key":"a-private-note", "content":"private-text"});
    let markdown = submit(
        "markdown-seed",
        vec![json!({"key":"omp:private-markdown","content":"private-text"})],
    );
    assert_eq!(
        markdown["structuredContent"]["state"], "accepted",
        "{markdown}"
    );
    let errors = [
        ("unsupported", "invalid_request", "unsupported_session_format", 1, vec![note(), session("{\"type\":\"private-format\"}\n".into())]),
        ("incomplete", "invalid_request", "incomplete_session_record", 0, vec![session(initial.trim_end().into()), note()]),
        ("changed", "source_conflict", "session_prefix_mismatch", 0, vec![session(format!("{OMP}{OMP_NEXT}")), note()]),
        ("shorter", "source_conflict", "session_shorter_than_stored", 0, vec![session(format!("{OMP_TITLE}{OMP}")), note()]),
        ("type-mismatch", "source_conflict", "source_type_mismatch", 1, vec![json!({"key":"z-private-note","content":"private-text"}), json!({"key":"omp:private-session","content":initial})]),
        ("session-key", "invalid_request", "invalid_source_key", 0, vec![json!({"type":"session","key":null,"content":OMP})]),
        ("session-string-key", "invalid_request", "invalid_source_key", 0, vec![json!({"type":"session","key":"private-key","content":OMP})]),
        ("session-onto-markdown", "source_conflict", "source_type_mismatch", 1, vec![note(), session(OMP.replace("private-session", "private-markdown"))]),
        ("markdown-key", "invalid_request", "invalid_source_key", 0, vec![json!({"type":"markdown","content":"private-text"})]),
    ].map(|(id, code, cause, index, sources)| {
        let reply = submit(id, sources);
        assert_eq!(reply["isError"], true, "{reply}");
        let error = reply["structuredContent"]["error"].clone();
        assert_eq!(error, json!({"code":code,"operation":"ingest","cause":cause,"request_id":id,"source_index":index,"retryability":"permanent","effect":"not_applied"}));
        assert!(!error.to_string().contains("private-"));
        error
    });
    let db = rusqlite::Connection::open(&fixture.vault).unwrap();
    let count: u64 = db.query_row("SELECT (SELECT count(*) FROM jobs) + (SELECT count(*) FROM sources) + (SELECT count(*) FROM originals)", [], |row| row.get(0)).unwrap();
    assert_eq!(count, 6);
    let logs = server.stop_and_logs();
    assert_attributed(&logs, &errors);
    assert_eq!(
        foreground_failures(&logs)
            .map(|event| event["source_index"].clone())
            .collect::<Vec<_>>(),
        errors
            .iter()
            .map(|error| error["source_index"].clone())
            .collect::<Vec<Value>>()
    );
}
