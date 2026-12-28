#[path = "support/run.rs"]
mod run;

use std::process::Command;

#[test]
fn version_reports_the_crate_version() {
    let output = run::output(Command::new(env!("CARGO_BIN_EXE_luggage")).arg("--version"));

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
        (
            "url='http://private-user@127.0.0.1/mcp'\ntoken_env='SECRET'\n",
            "invalid_loopback_url",
        ),
        (
            "url='http://:private-pass@127.0.0.1/mcp'\ntoken_env='SECRET'\n",
            "invalid_loopback_url",
        ),
        (
            "url='http://127.0.0.1/mcp#private-fragment'\ntoken_env='SECRET'\n",
            "invalid_loopback_url",
        ),
        (
            "url='http://[private-host/mcp'\ntoken_env='SECRET'\n",
            "invalid_loopback_url",
        ),
        (
            "url='http://192.0.2.1/mcp'\ntoken_env='LUGGAGE_TEST_UNSET'\n",
            "invalid_loopback_url",
        ),
        (
            "url='http://[2001:db8::1]/mcp'\ntoken_env='LUGGAGE_TEST_UNSET'\n",
            "invalid_loopback_url",
        ),
        (
            "url='http://0.0.0.0:7414/mcp'\ntoken_env='LUGGAGE_TEST_UNSET'\n",
            "invalid_loopback_url",
        ),
        ("token_env='LUGGAGE_TEST_UNSET'\n", "token_env_unavailable"),
    ] {
        std::fs::write(&config, contents).unwrap();
        let result = run::output(
            Command::new(env!("CARGO_BIN_EXE_luggage"))
                .args(["job", "example", "--json", "--config"])
                .arg(&config)
                .env_remove("LUGGAGE_TEST_UNSET"),
        );
        assert_eq!(result.status.code(), Some(1));
        assert!(result.stderr.is_empty());
        assert!(!String::from_utf8_lossy(&result.stdout).contains("private-"));
        let error = serde_json::from_slice::<serde_json::Value>(&result.stdout).unwrap();
        assert_eq!(error["error"]["code"], "configuration_failed");
        assert_eq!(error["error"]["cause"], cause);
    }
}

#[test]
fn missing_configuration_is_reported_without_its_path() {
    let dir = tempfile::tempdir().unwrap();
    for (home, cause) in [
        (Some(dir.path().join("private-home")), "config_unreadable"),
        (None, "home_unavailable"),
    ] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_luggage"));
        command
            .args(["job", "example", "--json"])
            .env_remove("HOME");
        if let Some(home) = home {
            command.env("HOME", home);
        }
        let result = run::output(&mut command);
        assert_eq!(result.status.code(), Some(1));
        assert!(!String::from_utf8_lossy(&result.stdout).contains("private-"));
        let error = serde_json::from_slice::<serde_json::Value>(&result.stdout).unwrap();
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
        &["search", "--"],
    ] {
        let output = run::output(Command::new(env!("CARGO_BIN_EXE_luggage")).args(args));

        assert_eq!(output.status.code(), Some(2), "arguments: {args:?}");
        assert!(output.stdout.is_empty());
        assert_eq!(
            output.stderr,
            b"Usage: luggage --version | serve [--config P] | job <id> [--json] [--config P] | search [--] <query> [--json] [--config P]\n"
        );
    }
}
