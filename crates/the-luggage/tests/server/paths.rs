use std::{
    fs,
    io::Write,
    path::{Path, PathBuf},
    process::Command,
};

use serde_json::{Value, json};

use crate::support::{Fixture, Server, assert_attributed, run};

pub(super) const LOCAL: &str = "local-ingestion-credential";

pub(super) fn enable(fixture: &Fixture, root: &Path) {
    fs::write(fixture.path().join("local-token"), LOCAL).unwrap();
    writeln!(
        fs::OpenOptions::new()
            .append(true)
            .open(fixture.path().join("server.toml"))
            .unwrap(),
        "\n[server_paths]\nroots=['{}']\ntoken_file='{}'",
        root.display(),
        fixture.path().join("local-token").display(),
    )
    .unwrap();
}

pub(super) fn client_config(
    fixture: &Fixture,
    address: std::net::SocketAddr,
    token: &str,
) -> PathBuf {
    let path = fixture.path().join("client.toml");
    fs::write(
        &path,
        format!(
            "url='http://{address}/mcp'\ntoken_file='{}'\n",
            fixture.path().join(token).display()
        ),
    )
    .unwrap();
    path
}

pub(super) fn cli(fixture: &Fixture, config: &Path, path: &Path, flags: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_luggage"));
    command
        .arg("ingest")
        .arg(path)
        .args(["--json", "--config"])
        .arg(config)
        .args(flags);
    command
        .env("HOME", fixture.path())
        .env_remove("XDG_CONFIG_HOME")
        .env_remove("GIT_CONFIG_GLOBAL")
        .env_remove("GIT_CONFIG_SYSTEM");
    command
}

pub(super) fn result(command: &mut Command, code: i32) -> Value {
    let output = run::output(command);
    assert_eq!(output.status.code(), Some(code), "{output:?}");
    serde_json::from_slice(&output.stdout).unwrap()
}

pub(super) fn local_tool(server: &Server, args: Value) -> Value {
    let reply: Value = server
        .post(
            "/mcp",
            Some(&format!("Bearer {LOCAL}")),
            crate::support::tool_request("luggage_ingest", args),
        )
        .json()
        .unwrap();
    reply["result"]["structuredContent"].clone()
}

#[test]
fn ordinary_mcp_cannot_open_paths_and_mixed_inputs_are_invalid() {
    let fixture = Fixture::new();
    let server = fixture.start();
    let mut errors = Vec::new();
    for (args, code, cause) in [
        (
            json!({"request_id":"path-only","path":"/private-path.md"}),
            "unauthorized",
            "server_path_not_allowed",
        ),
        (
            json!({"request_id":"mix","path":"/private-path.md","sources":[]}),
            "invalid_request",
            "invalid_tool_arguments",
        ),
        (
            json!({"request_id":"mix","path":null,"sources":[]}),
            "invalid_request",
            "invalid_tool_arguments",
        ),
        (
            json!({"request_id":"mix","sources":[],"dry_run":false}),
            "invalid_request",
            "invalid_tool_arguments",
        ),
        (
            json!({"request_id":"mix","path":"/private-path.md","dry_run":null}),
            "invalid_request",
            "invalid_tool_arguments",
        ),
    ] {
        let reply = server.tool("luggage_ingest", args);
        let error = &reply["result"]["structuredContent"]["error"];
        assert_eq!(error["code"], code, "{reply}");
        assert_eq!(error["cause"], cause, "{reply}");
        assert_eq!(error["effect"], "not_applied");
        assert!(!reply.to_string().contains("private-path"));
        errors.push(error.clone());
    }
    let logs = server.stop_and_logs();
    assert_attributed(&logs, &errors);
}

#[test]
fn cli_selects_only_allowed_git_entries_before_submission() {
    let fixture = Fixture::new();
    let root = fixture.path().join("checkout");
    let metadata = fixture.path().join("git-metadata");
    fs::create_dir_all(metadata.join("info")).unwrap();
    fs::create_dir_all(metadata.join("worktrees/linked")).unwrap();
    fs::write(metadata.join("worktrees/linked/commondir"), "../..\n").unwrap();
    for dir in ["hidden-tree", "ignored-dir", "nested", ".hidden"] {
        fs::create_dir_all(root.join(dir)).unwrap();
    }
    fs::write(
        root.join(".git"),
        "gitdir: ../git-metadata/worktrees/linked\n",
    )
    .unwrap();
    fs::write(
        root.join(".gitignore"),
        "ignored-dir/\n*.md\n!keep.md\n!local.md\n",
    )
    .unwrap();
    // Repository rules take precedence over info/exclude when they explicitly re-include a file.
    fs::write(metadata.join("info/exclude"), "local.md\nextra.markdown\n").unwrap();
    fs::write(root.join(".ignore"), "keep.md\n").unwrap();
    fs::write(root.join("nested/.gitignore"), "!nested.md\n").unwrap();
    for file in [
        "ignored-dir/keep.md",
        "ignored.md",
        "keep.md",
        "local.md",
        "extra.markdown",
        "nested/nested.md",
        "nested/other.md",
        ".hidden/keep.md",
        "other.txt",
    ] {
        fs::write(root.join(file), "content").unwrap();
    }
    std::os::unix::fs::symlink(root.join("keep.md"), root.join("link.markdown")).unwrap();
    enable(&fixture, &root);
    let server = fixture.start();
    let config = client_config(&fixture, server.address, "local-token");
    let dry = |path: &Path| result(&mut cli(&fixture, &config, path, &["--dry-run"]), 0);
    assert_eq!(
        dry(&root),
        json!({
            "schema_version":1,"dry_run":true,"vault":"work",
            "discovered":13,"excluded":9,"new":4,"unchanged":0,"modified":0,"refused":[]
        })
    );
    for target in ["ignored-dir/keep.md", "ignored.md", "link.markdown"] {
        let reply = dry(&root.join(target));
        assert_eq!(
            (reply["discovered"].as_u64(), reply["excluded"].as_u64()),
            (Some(1), Some(1)),
            "{reply}"
        );
    }
    let untracked = root.join("hidden-tree");
    fs::write(
        fixture.path().join(".gitconfig"),
        format!(
            "[core]\nexcludesFile = {}\n",
            fixture.path().join("global-excludes").display()
        ),
    )
    .unwrap();
    fs::write(fixture.path().join("global-excludes"), "global.markdown\n").unwrap();
    fs::write(untracked.join("global.markdown"), "ignored in Git only").unwrap();
    let reply = dry(&untracked);
    assert_eq!(
        (reply["discovered"].as_u64(), reply["excluded"].as_u64()),
        (Some(1), Some(1))
    );

    fs::remove_file(root.join(".git")).unwrap();
    fs::create_dir(untracked.join(".jj")).unwrap();
    fs::write(untracked.join(".gitignore"), "*.md\n").unwrap();
    fs::write(untracked.join("visible.md"), "visible").unwrap();
    let reply = dry(&untracked);
    assert_eq!(
        (reply["discovered"].as_u64(), reply["new"].as_u64()),
        (Some(3), Some(2))
    );

    fs::write(
        root.join(".git"),
        "gitdir: ../git-metadata/worktrees/linked\n",
    )
    .unwrap();
    fs::write(root.join("nested/.gitignore"), [0xff]).unwrap();
    let reply = result(&mut cli(&fixture, &config, &root, &["--no-wait"]), 1);
    assert_eq!(reply["error"]["cause"], "invalid_ignore_file");
    let db = rusqlite::Connection::open(&fixture.vault).unwrap();
    assert_eq!(
        db.query_row("SELECT count(*) FROM jobs", [], |row| row.get::<_, u64>(0))
            .unwrap(),
        0
    );
}

fn upstream(address: std::net::SocketAddr, token: &str, call: &Value) -> String {
    reqwest::blocking::Client::builder()
        .no_proxy()
        .build()
        .unwrap()
        .post(format!("http://{address}/mcp"))
        .header("accept", "application/json, text/event-stream")
        .bearer_auth(token)
        .json(call)
        .send()
        .unwrap()
        .error_for_status()
        .unwrap()
        .text()
        .unwrap()
}

#[test]
fn server_approves_open_handles_and_cli_decodes_each_safe_refusal() {
    use std::{
        ffi::CString,
        os::unix::fs::{PermissionsExt, symlink},
    };
    let fixture = Fixture::new();
    let root = fixture.path().join("private-notes");
    let sibling = fixture.path().join("private-notes-old");
    fs::create_dir(&root).unwrap();
    fs::create_dir(&sibling).unwrap();
    fs::write(sibling.join("outside.md"), "private-outside").unwrap();
    let note = root.join("note.MARKDOWN");
    fs::write(&note, "private-on-disk").unwrap();
    symlink(
        sibling.join("outside.md"),
        root.join("private-file-link.md"),
    )
    .unwrap();
    symlink(&sibling, root.join("private-directory-link")).unwrap();
    let fifo = CString::new(root.join("private-fifo.md").as_os_str().as_encoded_bytes()).unwrap();
    // The test owns the path; mkfifo receives a live nul-terminated string.
    assert_eq!(unsafe { libc::mkfifo(fifo.as_ptr(), 0o600) }, 0);
    let oversize = root.join("private-oversize.md");
    fs::File::create(&oversize)
        .unwrap()
        .set_len(32 * 1024 * 1024 + 1)
        .unwrap();
    fs::write(root.join("private-invalid.md"), [0xff]).unwrap();
    fs::write(root.join("private-extension.txt"), "not taken").unwrap();
    fs::write(root.join("private-\nkey.md"), "not taken").unwrap();
    let unreadable = root.join("private-mode.md");
    fs::write(&unreadable, "not read").unwrap();
    fs::set_permissions(&unreadable, fs::Permissions::from_mode(0o000)).unwrap();
    enable(&fixture, &root);
    let server = fixture.start();
    let ordinary = client_config(&fixture, server.address, "token");
    let refusal = result(&mut cli(&fixture, &ordinary, &root, &["--dry-run"]), 1);
    assert_eq!(refusal["error"]["cause"], "server_path_not_allowed");
    let mut errors = vec![refusal["error"].clone()];
    let outside = sibling.join("empty");
    fs::create_dir(&outside).unwrap();
    let local = client_config(&fixture, server.address, "local-token");
    let refusal = result(&mut cli(&fixture, &local, &outside, &["--dry-run"]), 1);
    assert_eq!(refusal["error"]["cause"], "path_outside_approved_roots");
    errors.push(refusal["error"].clone());
    assert_eq!(
        local_tool(
            &server,
            json!({"request_id":"dir","path":root,"dry_run":true})
        ),
        json!({"schema_version":1,"vault":"work","change":null})
    );
    assert_eq!(
        local_tool(
            &server,
            json!({"request_id":"note","path":root.join("../private-notes/note.MARKDOWN"),"dry_run":true})
        ),
        json!({"schema_version":1,"vault":"work","change":"new"})
    );
    let address = server.address;
    for (path, code, cause) in [
        (
            PathBuf::from("private-relative.md"),
            "invalid_request",
            "path_not_absolute",
        ),
        (
            root.join("private-missing.md"),
            "invalid_request",
            "path_unresolvable",
        ),
        (
            sibling.join("outside.md"),
            "invalid_request",
            "path_outside_approved_roots",
        ),
        (
            root.join("../private-notes-old/outside.md"),
            "invalid_request",
            "path_outside_approved_roots",
        ),
        (
            root.join("private-file-link.md"),
            "invalid_request",
            "path_outside_approved_roots",
        ),
        (
            root.join("private-directory-link/outside.md"),
            "invalid_request",
            "path_outside_approved_roots",
        ),
        (
            root.join("private-fifo.md"),
            "invalid_request",
            "path_not_regular_file",
        ),
        (root.clone(), "invalid_request", "path_not_regular_file"),
        (unreadable, "invalid_request", "path_unreadable"),
        (
            root.join("private-invalid.md"),
            "invalid_request",
            "path_content_not_utf8",
        ),
        (
            root.join("private-extension.txt"),
            "invalid_request",
            "unsupported_path_extension",
        ),
        (
            root.join("private-\nkey.md"),
            "invalid_request",
            "invalid_source_key",
        ),
        (oversize, "payload_too_large", "path_too_large"),
    ] {
        let proxy = super::peer::serve_call(move |mut call| {
            call["params"]["arguments"]["path"] = json!(path);
            call["params"]["arguments"]["dry_run"] = json!(false);
            (200, upstream(address, LOCAL, &call))
        });
        let config = client_config(&fixture, ([127, 0, 0, 1], proxy).into(), "local-token");
        let reply = result(&mut cli(&fixture, &config, &root, &["--dry-run"]), 1);
        assert_eq!(reply["error"]["code"], code, "{reply}");
        assert_eq!(reply["error"]["cause"], cause, "{reply}");
        assert_eq!(reply["error"]["effect"], "not_applied", "{reply}");
        assert!(!reply.to_string().contains("private-"));
        errors.push(reply["error"].clone());
    }
    let fake_key = format!("file:{}", note.canonicalize().unwrap().display());
    let supplied = server.tool(
        "luggage_ingest",
        json!({
            "request_id":"supplied","sources":[{"key":fake_key,"content":"supplied-text"}]
        }),
    );
    assert_eq!(
        supplied["result"]["structuredContent"]["sources"][0]["bytes"],
        13
    );
    let logs = server.stop_and_logs();
    assert_attributed(&logs, &errors);
    assert!(!logs.iter().any(|line| line.contains(LOCAL)));
}

#[test]
fn unreadable_directory_aborts_before_any_submission() {
    use std::os::unix::fs::PermissionsExt;
    let fixture = Fixture::new();
    let root = fixture.path().join("approved");
    let denied = root.join("z-denied");
    fs::create_dir_all(&denied).unwrap();
    fs::write(root.join("a.md"), "not submitted").unwrap();
    fs::set_permissions(&denied, fs::Permissions::from_mode(0o000)).unwrap();
    enable(&fixture, &root);
    let server = fixture.start();
    let config = client_config(&fixture, server.address, "local-token");
    let output = run::output(&mut cli(&fixture, &config, &root, &["--no-wait"]));
    fs::set_permissions(&denied, fs::Permissions::from_mode(0o700)).unwrap();
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let reply: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(reply["error"]["cause"], "walk_unreadable");
    let db = rusqlite::Connection::open(&fixture.vault).unwrap();
    assert_eq!(
        db.query_row("SELECT count(*) FROM jobs", [], |row| row.get::<_, u64>(0))
            .unwrap(),
        0
    );
}

#[test]
fn losing_the_submission_reply_replays_the_same_id_and_job() {
    use std::{io::BufReader, net::TcpListener};
    let fixture = Fixture::new();
    let root = fixture.path().join("approved");
    fs::create_dir(&root).unwrap();
    fs::write(root.join("note.md"), "retained").unwrap();
    enable(&fixture, &root);
    let server = fixture.start();
    let address = server.address;
    let listener = run::with_spawn_lock(|| TcpListener::bind("127.0.0.1:0").unwrap());
    let config = client_config(&fixture, listener.local_addr().unwrap(), "local-token");
    let relay = std::thread::spawn(move || {
        let mut accepted: Option<(Value, Value)> = None;
        for i in 0..3 {
            let (socket, _) = listener.accept().unwrap();
            let mut socket = BufReader::new(socket);
            let request = super::peer::read_call(&mut socket);
            let raw = upstream(address, LOCAL, &request);
            let reply: Value = serde_json::from_str(&raw).unwrap();
            assert_ne!(reply["result"]["isError"], true, "{reply}");
            if i == 1 {
                accepted = Some((
                    request["params"]["arguments"]["request_id"].clone(),
                    reply["result"]["structuredContent"]["job_id"].clone(),
                ));
                // A 200 response cut short after commit is not a negative acknowledgement.
                write!(socket.get_mut(), "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{{", raw.len()).unwrap();
                continue;
            }
            if let Some((id, job)) = &accepted {
                assert_eq!(request["params"]["arguments"]["request_id"], *id);
                assert_eq!(reply["result"]["structuredContent"]["job_id"], *job);
            }
            write!(socket.get_mut(), "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{raw}", raw.len()).unwrap();
        }
        accepted.unwrap().1
    });
    let outcome = result(&mut cli(&fixture, &config, &root, &["--no-wait"]), 3);
    assert_eq!(
        outcome["jobs"][0]["receipt"]["job_id"],
        relay.join().unwrap()
    );
    let db = rusqlite::Connection::open(&fixture.vault).unwrap();
    assert_eq!(
        db.query_row("SELECT count(*) FROM jobs", [], |row| row.get::<_, u64>(0))
            .unwrap(),
        1
    );
}
