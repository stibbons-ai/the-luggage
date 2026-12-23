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
