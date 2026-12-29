use std::{
    fs,
    path::PathBuf,
    process::{Command, Output},
    time::Instant,
};

use luggage_application::Embedder;
use serde_json::{Value, json};

use super::support::{Fixture, Server, TOKEN, run};

pub(super) struct Cli(PathBuf);

impl Cli {
    pub(super) fn new(fixture: &Fixture, server: &Server) -> Self {
        let config = fixture.path().join("client.toml");
        fs::write(
            &config,
            format!(
                "url='http://{}/mcp'\ntoken_env='LUGGAGE_TEST_TOKEN'\n",
                server.address
            ),
        )
        .unwrap();
        Self(config)
    }

    pub(super) fn search(&self, query: &str, options: &[&str]) -> Output {
        run::output(
            Command::new(env!("CARGO_BIN_EXE_luggage"))
                .args(["search", query, "--config"])
                .arg(&self.0)
                .args(options)
                .env("LUGGAGE_TEST_TOKEN", TOKEN),
        )
    }
}

fn structured(reply: &Value) -> &Value {
    reply
        .pointer("/result/structuredContent")
        .unwrap_or_else(|| panic!("{reply}"))
}

fn search(server: &Server, args: Value) -> Value {
    structured(&server.tool("luggage_search", args)).clone()
}

fn submit(server: &Server, id: &str, sources: Value) -> Value {
    let reply = server.tool("luggage_ingest", json!({"request_id":id,"sources":sources}));
    let accepted = structured(&reply);
    server.ready(
        accepted["job_id"]
            .as_str()
            .unwrap_or_else(|| panic!("{reply}")),
    );
    accepted.clone()
}

#[test]
fn mcp_and_cli_enforce_search_argument_bounds() {
    let fixture = Fixture::new();
    let server = fixture.start();
    let cli = Cli::new(&fixture, &server);
    let maximal_source = "\\\"".repeat(512);
    let excessive_source = format!("{maximal_source}x");
    for (flag, argument, input, value, cause) in [
        (
            "--mode",
            "mode",
            "unknown",
            json!("unknown"),
            "invalid_tool_arguments",
        ),
        ("--limit", "limit", "0", json!(0), "invalid_search_limit"),
        ("--limit", "limit", "51", json!(51), "invalid_search_limit"),
        (
            "--max-tokens",
            "max_tokens",
            "511",
            json!(511),
            "invalid_search_budget",
        ),
        (
            "--max-tokens",
            "max_tokens",
            "16385",
            json!(16385),
            "invalid_search_budget",
        ),
        ("--source", "source", "", json!(""), "invalid_source_key"),
        (
            "--source",
            "source",
            excessive_source.as_str(),
            json!(excessive_source),
            "invalid_source_key",
        ),
        (
            "--source-type",
            "source_type",
            "file",
            json!("file"),
            "invalid_source_type",
        ),
        (
            "--recorded-from",
            "recorded_from_unix_ms",
            "-1",
            json!(-1),
            "invalid_recording_interval",
        ),
        (
            "--recorded-until",
            "recorded_until_unix_ms",
            "0",
            json!(0),
            "invalid_recording_interval",
        ),
    ] {
        let mut args = json!({"query":"needle"});
        args[argument] = value;
        let reply = search(&server, args);
        assert_eq!(reply["error"]["cause"], cause, "{reply}");
        let result = cli.search("needle", &[flag, input, "--json"]);
        assert_eq!(result.status.code(), Some(1), "{result:?}");
        assert_eq!(
            serde_json::from_slice::<Value>(&result.stdout).unwrap(),
            reply
        );
    }
    for options in [
        vec!["--limit"],
        vec!["--limit", "abc"],
        vec!["--limit", "1", "--limit", "2"],
        vec!["--extra", "1"],
    ] {
        assert_eq!(
            cli.search("needle", &options).status.code(),
            Some(2),
            "{options:?}"
        );
    }
    for args in [
        json!({}),
        json!({"query":"x","extra":true}),
        json!({"query":"x","limit":null}),
        json!({"query":"x","max_tokens":512.5}),
        json!({"query":"x","recorded_until_unix_ms":9223372036854775808_u64}),
    ] {
        assert_eq!(
            search(&server, args)["error"]["cause"],
            "invalid_tool_arguments"
        );
    }
    for (args, options) in [
        (json!({"query":"needle"}), vec!["--json"]),
        (
            json!({"query":"needle","mode":"semantic","limit":1,"max_tokens":512,"source":maximal_source,
            "source_type":"session","recorded_from_unix_ms":0,"recorded_until_unix_ms":i64::MAX}),
            vec![
                "--json",
                "--mode",
                "semantic",
                "--limit",
                "1",
                "--max-tokens",
                "512",
                "--source",
                &maximal_source,
                "--source-type",
                "session",
                "--recorded-from",
                "0",
                "--recorded-until",
                "9223372036854775807",
            ],
        ),
        (
            json!({"query":"needle","mode":"lexical","limit":50,"max_tokens":16384,"source":"a",
            "source_type":"markdown","recorded_from_unix_ms":1,"recorded_until_unix_ms":2}),
            vec![
                "--json",
                "--mode",
                "lexical",
                "--limit",
                "50",
                "--max-tokens",
                "16384",
                "--source",
                "a",
                "--source-type",
                "markdown",
                "--recorded-from",
                "1",
                "--recorded-until",
                "2",
            ],
        ),
    ] {
        let output = cli.search("needle", &options);
        assert!(output.status.success(), "{output:?}");
        let result: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(result["mode"], args["mode"].as_str().unwrap_or("hybrid"));
        assert_eq!(result, search(&server, args));
    }
}

#[test]
fn filters_select_provenance_and_original_recording_time() {
    let fixture = Fixture::new();
    let server = fixture.start();
    let cli = Cli::new(&fixture, &server);
    let first = submit(
        &server,
        "first",
        json!([{"key":"note","content":"needle Markdown"}]),
    );
    submit(
        &server,
        "second",
        json!([{"key":"session-note","content":"needle session"}]),
    );
    let replay = submit(
        &server,
        "replay",
        json!([{"key":"note","content":"needle Markdown"}]),
    );
    assert_ne!(first["job_id"], replay["job_id"]);
    // There is no session ingestion command. Seed the valid type on the stored source.
    rusqlite::Connection::open(&fixture.vault)
        .unwrap()
        .execute(
            "UPDATE sources SET type='session' WHERE key='session-note'",
            [],
        )
        .unwrap();
    let recorded = first["accepted_at_unix_ms"].as_i64().unwrap();
    let end = recorded + 1;
    let exact = search(
        &server,
        json!({"query":"needle","mode":"lexical","source":"note",
        "source_type":"markdown","recorded_from_unix_ms":recorded,"recorded_until_unix_ms":end}),
    );
    assert_eq!(exact["hits"].as_array().unwrap().len(), 1, "{exact}");
    assert_eq!(exact["hits"][0]["source"]["key"], "note");
    assert_eq!(exact["hits"][0]["recorded_at_unix_ms"], recorded);
    let output = cli.search(
        "needle",
        &[
            "--mode",
            "lexical",
            "--source",
            "note",
            "--source-type",
            "markdown",
            "--recorded-from",
            &recorded.to_string(),
            "--recorded-until",
            &end.to_string(),
            "--json",
        ],
    );
    assert!(output.status.success(), "{output:?}");
    assert_eq!(
        serde_json::from_slice::<Value>(&output.stdout).unwrap(),
        exact
    );
    for bound in ["recorded_until_unix_ms", "recorded_from_unix_ms"] {
        let mut args = json!({"query":"needle","mode":"lexical","source":"note"});
        args[bound] = json!(if bound == "recorded_until_unix_ms" {
            recorded
        } else {
            end
        });
        assert_eq!(search(&server, args)["hits"], json!([]));
    }
    let session = search(
        &server,
        json!({"query":"needle","mode":"lexical","source_type":"session"}),
    );
    assert_eq!(session["hits"].as_array().unwrap().len(), 1, "{session}");
    assert_eq!(session["hits"][0]["source"]["key"], "session-note");
    assert_eq!(session["hits"][0]["source"]["type"], "session");
    assert_eq!(
        search(
            &server,
            json!({"query":"needle","recorded_from_unix_ms":recorded,"recorded_until_unix_ms":recorded})
        )["error"]["cause"],
        "invalid_recording_interval"
    );
}

#[test]
fn budget_counts_the_delivered_text_and_keeps_a_ranked_prefix() {
    let fixture = Fixture::new();
    let server = fixture.start();
    let tokenizer = luggage_ollama::Ollama::new("http://127.0.0.1:0").unwrap();
    let cold = Instant::now();
    let startup_reply = server.tool("luggage_search", json!({"query":"needle","mode":"lexical"}));
    let server_cold = cold.elapsed();
    let text = startup_reply["result"]["content"][0]["text"]
        .as_str()
        .unwrap();
    let cold = Instant::now();
    assert!(tokenizer.count_tokens(text).unwrap() < 512);
    println!(
        "first tokenizer load and count: {:?}; first search over MCP: {server_cold:?}",
        cold.elapsed()
    );

    let escaped = "\u{1}\u{2}\u{3}\\\"";
    let content = format!(
        "# {}\nneedle {}",
        escaped.repeat(100),
        format!("龍🧑‍🎨鄧黴⿰ä{escaped}").repeat(100)
    );
    let sources: Vec<_> = (0..12)
        .map(|id| json!({"key":format!("{id:02}{}", "\\\"".repeat(511)),"content":content}))
        .collect();
    submit(&server, "budget", json!(sources));
    let plain: Vec<_> = (0..12)
        .map(|id| json!({"key":format!("plain-{id}"),"content":"plain"}))
        .collect();
    submit(&server, "default-limit", json!(plain));
    let plain = search(&server, json!({"query":"plain","mode":"lexical"}));
    assert_eq!(plain["hits"].as_array().unwrap().len(), 10);
    assert_eq!(plain["omitted_hits"], 0);
    let call = |budget, limit| {
        let mut args = json!({"query":"needle","mode":"lexical","limit":limit});
        if let Some(budget) = budget {
            args["max_tokens"] = json!(budget);
        }
        let reply = server.tool("luggage_search", args);
        let text = reply["result"]["content"][0]["text"].as_str().unwrap();
        let data = structured(&reply);
        assert_eq!(serde_json::from_str::<Value>(text).unwrap(), *data);
        assert_eq!(data["mode"], "lexical", "{reply}");
        let tokens = tokenizer.count_tokens(text).unwrap();
        let budget = budget.unwrap_or(4096);
        assert!(tokens <= budget, "{tokens} > {budget}");
        println!(
            "budget {budget}: {tokens} tokens, {} bytes, {} hits, {} omitted",
            text.len(),
            data["hits"].as_array().unwrap().len(),
            data["omitted_hits"]
        );
        data.clone()
    };
    let large = call(Some(16384), 10);
    let large_hits = large["hits"].as_array().unwrap();
    assert!(large_hits.len() > 1);
    assert_eq!(large["omitted_hits"], 10 - large_hits.len());
    assert_eq!(call(Some(16384), 1)["omitted_hits"], 0);
    assert!(
        large_hits[0]["excerpt"]
            .as_str()
            .unwrap()
            .contains("龍🧑‍🎨鄧黴⿰ä")
    );
    for small in [call(None, 10), call(Some(512), 10)] {
        let hits = small["hits"].as_array().unwrap();
        assert!(hits.len() < large_hits.len());
        assert_eq!(hits.as_slice(), &large_hits[..hits.len()]);
        assert_eq!(small["omitted_hits"], 10 - hits.len());
    }
}
