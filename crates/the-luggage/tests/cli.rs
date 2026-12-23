use std::process::Command;

#[test]
fn version_reports_the_crate_version() {
    let output = Command::new(env!("CARGO_BIN_EXE_luggage"))
        .arg("--version")
        .output()
        .unwrap();

    assert_eq!(output.status.code(), Some(0));
    assert_eq!(
        output.stdout,
        concat!("luggage ", env!("CARGO_PKG_VERSION"), "\n").as_bytes()
    );
    assert!(output.stderr.is_empty());
}

#[test]
fn client_config_refuses_inline_credentials_and_non_loopback_urls() {
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("client.toml");
    for (contents, cause) in [
        ("token='private-inline-value'\n", "invalid_config"),
        (
            "url='https://127.0.0.1/mcp'\ntoken_env='SECRET'\n",
            "invalid_loopback_url",
        ),
        (
            "url='http://example.test/mcp'\ntoken_env='SECRET'\n",
            "invalid_loopback_url",
        ),
    ] {
        std::fs::write(&config, contents).unwrap();
        let result = Command::new(env!("CARGO_BIN_EXE_luggage"))
            .args(["job", "example", "--json", "--config"])
            .arg(&config)
            .output()
            .unwrap();
        assert_eq!(result.status.code(), Some(1));
        assert!(result.stderr.is_empty());
        assert!(!String::from_utf8_lossy(&result.stdout).contains("private-inline-value"));
        let error = serde_json::from_slice::<serde_json::Value>(&result.stdout).unwrap();
        assert_eq!(error["error"]["code"], "configuration_failed");
        assert_eq!(error["error"]["cause"], cause);
    }
}

#[test]
fn invalid_invocations_report_usage() {
    for args in [
        &[][..],
        &["--unknown"],
        &["--version", "extra"],
        &["job"],
        &["job", "--json"],
        &["job", "id", "--config"],
        &["job", "id", "--json", "--json"],
        &["serve", "--config"],
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_luggage"))
            .args(args)
            .output()
            .unwrap();

        assert_eq!(output.status.code(), Some(2), "arguments: {args:?}");
        assert!(output.stdout.is_empty());
        assert_eq!(
            output.stderr,
            b"Usage: luggage --version | serve [--config P] | job <id> [--json] [--config P]\n"
        );
    }
}
