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

fn git(fixture: &Fixture, root: &Path, args: &[&std::ffi::OsStr]) -> Vec<u8> {
    let output = Command::new("git")
        .args(["-c", "commit.gpgsign=false", "-C"])
        .arg(root)
        .args(args)
        .envs([
            ("GIT_AUTHOR_NAME", "Synthetic"),
            ("GIT_COMMITTER_NAME", "Synthetic"),
            ("GIT_AUTHOR_EMAIL", "synthetic@example.test"),
            ("GIT_COMMITTER_EMAIL", "synthetic@example.test"),
        ])
        .env("HOME", fixture.path())
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env_remove("XDG_CONFIG_HOME")
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    output.stdout
}

#[test]
fn cli_selects_only_allowed_git_entries_before_submission() {
    use std::{ffi::OsStr, os::unix::fs::PermissionsExt};

    let fixture = Fixture::new();
    let root = fixture.path().join("checkout");
    let metadata = fixture.path().join("git metadata ");
    let linked = fixture.path().join("linked");
    let unrelated = fixture.path().join("unrelated");
    fs::create_dir(&unrelated).unwrap();
    git(&fixture, &unrelated, &["init".as_ref()]);
    let git_config = |key: &str, value: &OsStr| {
        git(&fixture, &root, &["config".as_ref(), key.as_ref(), value]);
    };
    fs::create_dir(&root).unwrap();
    git(
        &fixture,
        &root,
        &[
            "init".as_ref(),
            "--separate-git-dir".as_ref(),
            metadata.as_os_str(),
        ],
    );
    git(
        &fixture,
        &root,
        &[
            "commit".as_ref(),
            "--allow-empty".as_ref(),
            "-m".as_ref(),
            "fixture".as_ref(),
        ],
    );
    git(
        &fixture,
        &root,
        &["worktree".as_ref(), "add".as_ref(), linked.as_os_str()],
    );
    for dir in ["ignored/sub", "all", "nested", ".hidden", "inner"] {
        fs::create_dir_all(root.join(dir)).unwrap();
    }
    git(&fixture, &root.join("inner"), &["init".as_ref()]);
    let global = fixture.path().join("excludes");
    fs::write(&global, "global.md\n!info.md\n").unwrap();
    git_config("core.excludesFile", global.as_os_str());
    git_config("core.ignoreCase", "true".as_ref());
    git_config("core.precomposeUnicode", "true".as_ref());
    fs::write(metadata.join("info/exclude"), "info.md\nlocal.md\n").unwrap();
    fs::write(root.join(".gitignore"), "ignored/\ncase.md\nsecret*.md\n!{secret,other}.md\n{private,other}.md\ncafé.md\ntracked.md\nall/*.md\n!local.md\nnested/*.md\ninner/*.md\n\\[ab].md\n").unwrap();
    fs::write(root.join("nested/.gitignore"), "!keep.md\n").unwrap();
    let ignored = [
        "ignored/sub/note.md",
        "CASE.md",
        "global.md",
        "info.md",
        "secret.md",
        "{private,other}.md",
        "cafe\u{301}.md",
        "tracked.md",
        "all/one.md",
        "all/two.md",
        "nested/skip.md",
        "[ab].md",
    ];
    let taken = [
        "b.md",
        "{secret,other}.md",
        "local.md",
        "nested/keep.md",
        ".hidden/keep.md",
        "inner/keep.md",
    ];
    for file in ignored.into_iter().chain(taken) {
        fs::write(root.join(file), "content").unwrap();
    }
    git(
        &fixture,
        &root,
        &["add".as_ref(), "-f".as_ref(), "tracked.md".as_ref()],
    );
    fs::write(linked.join("info.md"), "excluded in linked checkout").unwrap();
    fs::write(linked.join("linked.md"), "selected in linked checkout").unwrap();
    assert!(
        Command::new("mkfifo")
            .arg(root.join("not-listed.md"))
            .status()
            .unwrap()
            .success()
    );
    std::os::unix::fs::symlink(root.join("local.md"), root.join("link.markdown")).unwrap();
    let hook = fixture.path().join("fsmonitor");
    let marker = fixture.path().join("hook-ran");
    fs::write(&hook, format!("#!/bin/sh\ntouch '{}'\n", marker.display())).unwrap();
    fs::set_permissions(&hook, fs::Permissions::from_mode(0o700)).unwrap();
    git_config("core.fsmonitor", hook.as_os_str());

    enable(&fixture, fixture.path());
    let server = fixture.start();
    let config = client_config(&fixture, server.address, "local-token");
    let run = |target: &Path, exit| {
        result(
            cli(&fixture, &config, target, &["--no-wait"])
                .env("GIT_DIR", fixture.path().join("missing"))
                .env("GIT_INDEX_FILE", root.join(".gitignore"))
                .env("GIT_COMMON_DIR", unrelated.join(".git")),
            exit,
        )
    };
    let expected_paths = |base: &Path, names: &[&str]| {
        let mut paths: Vec<_> = names
            .iter()
            .map(|name| json!(base.join(name).canonicalize().unwrap()))
            .collect();
        paths.sort_by(|a, b| a.as_str().cmp(&b.as_str()));
        paths
    };
    let accepted = |reply: &Value| {
        let mut paths: Vec<_> = reply["jobs"]
            .as_array()
            .unwrap()
            .iter()
            .map(|job| job["path"].clone())
            .collect();
        paths.sort_by(|a, b| a.as_str().cmp(&b.as_str()));
        paths
    };
    let reply = run(&root, 3);
    assert_eq!(accepted(&reply), expected_paths(&root, &taken));
    assert_eq!(reply["excluded"], 15);
    assert_eq!(reply["discovered"], 21);
    let inherited_excludes = fixture.path().join("inherited-excludes");
    fs::write(&inherited_excludes, "keep.md\n").unwrap();
    let reply = result(
        cli(
            &fixture,
            &config,
            &root.join(".hidden/keep.md"),
            &["--no-wait"],
        )
        .env("GIT_CONFIG_COUNT", "1")
        .env("GIT_CONFIG_KEY_0", "core.excludesFile")
        .env("GIT_CONFIG_VALUE_0", &inherited_excludes),
        1,
    );
    assert_eq!(reply["excluded"], 1);
    assert_eq!(reply["jobs"], json!([]));
    let direct_fifo = run(&root.join("not-listed.md"), 1);
    assert_eq!(direct_fifo["discovered"], 1);
    assert_eq!(direct_fifo["excluded"], 1);
    assert_eq!(direct_fifo["jobs"], json!([]));
    assert_eq!(
        accepted(&run(&linked, 3)),
        expected_paths(&linked, &["linked.md"])
    );
    assert_eq!(
        accepted(&run(&root.join("{secret,other}.md"), 3)),
        expected_paths(&root, &["{secret,other}.md"])
    );
    for name in ignored.into_iter().chain(["link.markdown", "ignored/sub"]) {
        let reply = run(&root.join(name), 1);
        assert_eq!(reply["jobs"], json!([]), "{name}");
        assert_eq!(reply["excluded"], 1, "{name}");
    }
    assert_eq!(run(&root.join("all"), 1)["excluded"], 2);
    assert!(!marker.exists());
}

#[test]
fn plain_directory_walk_applies_rules_in_a_nested_checkout() {
    let fixture = Fixture::new();
    let root = fixture.path().join("plain");
    let checkout = root.join("below/checkout");
    fs::create_dir_all(&checkout).unwrap();
    git(&fixture, &checkout, &["init".as_ref()]);
    fs::write(checkout.join(".gitignore"), "secret.md\n").unwrap();
    fs::write(checkout.join("secret.md"), "excluded").unwrap();
    let kept = checkout.join("keep.md");
    fs::write(&kept, "selected").unwrap();
    enable(&fixture, &root);
    let server = fixture.start();
    let config = client_config(&fixture, server.address, "local-token");
    let reply = result(&mut cli(&fixture, &config, &root, &["--no-wait"]), 3);
    assert_eq!(reply["excluded"], 2);
    assert_eq!(reply["jobs"].as_array().unwrap().len(), 1);
    assert_eq!(
        reply["jobs"][0]["path"],
        json!(kept.canonicalize().unwrap())
    );
}

#[test]
fn innermost_named_checkout_controls_selection() {
    let fixture = Fixture::new();
    let outer = fixture.path().join("outer");
    let inner = outer.join("inner");
    let subdir = inner.join("subdir");
    fs::create_dir_all(&subdir).unwrap();
    git(&fixture, &outer, &["init".as_ref()]);
    git(&fixture, &inner, &["init".as_ref()]);
    fs::write(outer.join(".gitignore"), "inner/\n").unwrap();
    let note = subdir.join("note.md");
    fs::write(&note, "eligible").unwrap();
    enable(&fixture, &outer);
    let server = fixture.start();
    let config = client_config(&fixture, server.address, "local-token");
    let preview = |target: &Path| result(&mut cli(&fixture, &config, target, &["--dry-run"]), 0);
    let repository = preview(&inner);
    let file = preview(&note);
    fs::remove_file(outer.join(".gitignore")).unwrap();
    let directory = preview(&subdir);
    for (target, reply) in [(&inner, repository), (&note, file), (&subdir, directory)] {
        assert_eq!(reply["new"], 1, "{target:?}: {reply}");
    }
}

#[test]
fn plain_walk_excludes_file_and_directory_links() {
    use std::os::unix::fs::symlink;

    let fixture = Fixture::new();
    let plain = fixture.path().join("plain");
    let checkout = fixture.path().join("checkout");
    let ignored = checkout.join("private");
    fs::create_dir_all(plain.join("dir")).unwrap();
    fs::create_dir_all(&ignored).unwrap();
    git(&fixture, &checkout, &["init".as_ref()]);
    fs::write(checkout.join(".gitignore"), "private/\n").unwrap();
    fs::write(ignored.join("note.md"), "ignored").unwrap();
    fs::write(plain.join("dir/note.md"), "eligible").unwrap();
    symlink("dir/note.md", plain.join("link.md")).unwrap();
    symlink("dir", plain.join("dirlink")).unwrap();
    symlink(ignored, plain.join("private-link")).unwrap();
    enable(&fixture, fixture.path());
    let server = fixture.start();
    let config = client_config(&fixture, server.address, "local-token");
    let reply = result(&mut cli(&fixture, &config, &plain, &["--dry-run"]), 0);
    assert_eq!(reply["new"], 1, "{reply}");
    assert_eq!(reply["excluded"], 3, "{reply}");
}

fn assert_no_jobs(fixture: &Fixture) {
    let db = rusqlite::Connection::open(&fixture.vault).unwrap();
    assert_eq!(
        db.query_row("SELECT count(*) FROM jobs", [], |row| row.get::<_, u64>(0))
            .unwrap(),
        0
    );
}

#[test]
fn sparse_non_cone_refuses_missing_rules_for_directory_file_and_nested_checkout() {
    let fixture = Fixture::new();
    let outer = fixture.path().join("outer");
    let root = outer.join("nested");
    let docs = root.join("docs");
    fs::create_dir_all(&docs).unwrap();
    git(&fixture, &outer, &["init".as_ref()]);
    let setup = |args: &[&str]| {
        git(
            &fixture,
            &root,
            &args.iter().map(AsRef::as_ref).collect::<Vec<_>>(),
        )
    };
    setup(&["init"]);
    fs::write(root.join(".gitignore"), "private.md\n").unwrap();
    fs::write(docs.join("tracked.txt"), "keep the directory").unwrap();
    setup(&["add", "."]);
    setup(&["commit", "-m", "fixture"]);
    setup(&["sparse-checkout", "set", "--no-cone", "/docs/"]);
    assert!(!root.join(".gitignore").exists());
    let note = docs.join("private.md");
    fs::write(&note, "ignored").unwrap();

    enable(&fixture, &outer);
    let server = fixture.start();
    let config = client_config(&fixture, server.address, "local-token");
    let outputs = [&docs, &note, &outer].map(|target| {
        run::output(
            cli(&fixture, &config, target, &["--no-wait"])
                .env("GIT_INDEX_FILE", root.join("missing-index")),
        )
    });
    let exits = outputs.each_ref().map(|output| output.status.code());
    assert_eq!(exits, [Some(1); 3], "{outputs:?}");
    for output in outputs {
        let reply: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(reply["error"]["cause"], "git_selection_failed", "{reply}");
    }
    assert_no_jobs(&fixture);
}

#[test]
fn sparse_cone_refuses_missing_rules_only_when_the_directory_exists() {
    let fixture = Fixture::new();
    let root = fixture.path().join("checkout");
    let docs = root.join("docs");
    let y = root.join("y");
    fs::create_dir_all(&docs).unwrap();
    fs::create_dir(&y).unwrap();
    let setup = |args: &[&str]| {
        git(
            &fixture,
            &root,
            &args.iter().map(AsRef::as_ref).collect::<Vec<_>>(),
        )
    };
    setup(&["init"]);
    fs::write(docs.join(".gitignore"), "local.md\n").unwrap();
    fs::write(y.join(".gitignore"), "ignored.md\n").unwrap();
    setup(&["add", "."]);
    setup(&["commit", "-m", "fixture"]);
    setup(&["sparse-checkout", "set", "--cone", "--sparse-index", "y"]);
    assert!(!docs.exists());

    fs::create_dir(&docs).unwrap();
    fs::write(docs.join("local.md"), "ignored").unwrap();
    let kept = y.join("keep.md");
    fs::write(&kept, "eligible").unwrap();
    fs::write(y.join("ignored.md"), "ignored").unwrap();

    enable(&fixture, &root);
    let server = fixture.start();
    let config = client_config(&fixture, server.address, "local-token");
    let command = || cli(&fixture, &config, &root, &["--no-wait"]);
    let reply = result(&mut command(), 1);
    assert_eq!(reply["error"]["cause"], "git_selection_failed", "{reply}");
    assert_no_jobs(&fixture);

    fs::remove_dir_all(&docs).unwrap();
    let reply = result(&mut command(), 3);
    assert_eq!(reply["jobs"].as_array().unwrap().len(), 1, "{reply}");
    assert_eq!(
        reply["jobs"][0]["path"],
        json!(kept.canonicalize().unwrap())
    );
    assert_eq!(reply["excluded"], 2, "{reply}");
}

#[test]
fn sparse_guard_recognizes_lowercase_skip_worktree_tag() {
    let fixture = Fixture::new();
    let root = fixture.path().join("checkout");
    fs::create_dir(&root).unwrap();
    let setup = |args: &[&str]| {
        git(
            &fixture,
            &root,
            &args.iter().map(AsRef::as_ref).collect::<Vec<_>>(),
        )
    };
    setup(&["init"]);
    let ignore = root.join(".gitignore");
    fs::write(&ignore, "private.md\n").unwrap();
    setup(&["add", ".gitignore"]);
    setup(&["update-index", "--skip-worktree", ".gitignore"]);
    setup(&["update-index", "--assume-unchanged", ".gitignore"]);
    assert_eq!(setup(&["ls-files", "-v"]), b"s .gitignore\n");
    fs::remove_file(&ignore).unwrap();
    fs::write(root.join("private.md"), "ignored").unwrap();

    enable(&fixture, &root);
    let server = fixture.start();
    let config = client_config(&fixture, server.address, "local-token");
    let reply = result(&mut cli(&fixture, &config, &root, &["--no-wait"]), 1);
    assert_eq!(reply["error"]["cause"], "git_selection_failed", "{reply}");
    assert_no_jobs(&fixture);
}

#[test]
fn every_git_call_disables_lazy_fetching() {
    use std::{env, os::unix::fs::PermissionsExt};

    let fixture = Fixture::new();
    let root = fixture.path().join("checkout");
    fs::create_dir(&root).unwrap();
    git(&fixture, &root, &["init".as_ref()]);
    fs::write(root.join("note.md"), "eligible").unwrap();

    let real_git = env::split_paths(&env::var_os("PATH").unwrap())
        .map(|dir| dir.join("git"))
        .find(|path| {
            path.metadata()
                .is_ok_and(|meta| meta.is_file() && meta.permissions().mode() & 0o111 != 0)
        })
        .expect("Git on the test PATH")
        .canonicalize()
        .unwrap();
    let bin = fixture.path().join("bin");
    fs::create_dir(&bin).unwrap();
    let recording_git = bin.join("git");
    fs::write(
        &recording_git,
        r#"#!/bin/sh
{
    printf '%s\t' "${GIT_NO_LAZY_FETCH-unset}" "$@"
    printf '\n'
} >> "$TRACE_GIT_CALLS"
exec "$REAL_GIT" "$@"
"#,
    )
    .unwrap();
    fs::set_permissions(&recording_git, fs::Permissions::from_mode(0o700)).unwrap();

    enable(&fixture, &root);
    let server = fixture.start();
    let config = client_config(&fixture, server.address, "local-token");
    let log = fixture.path().join("git-calls");
    for (flag, code) in [("--dry-run", 0), ("--no-wait", 3)] {
        fs::write(&log, "").unwrap();
        result(
            cli(&fixture, &config, &root, &[flag])
                .env("PATH", &bin)
                .env("REAL_GIT", &real_git)
                .env("TRACE_GIT_CALLS", &log)
                .env("GIT_CONFIG_NOSYSTEM", "1")
                .env("GIT_NO_LAZY_FETCH", "0"),
            code,
        );
        let calls = fs::read_to_string(&log).unwrap();
        let observed: Vec<_> = calls
            .lines()
            .map(|line| {
                let (value, args) = line.split_once('\t').unwrap();
                let kind = match args.split_once("\tls-files\t") {
                    Some((_, args)) if args.split('\t').any(|arg| arg == "-v") => "index",
                    Some((_, args)) if args.split('\t').any(|arg| arg == "--ignored") => "ignored",
                    Some((_, args)) if args.split('\t').any(|arg| arg == "--others") => "selection",
                    _ => "unexpected",
                };
                (kind, value)
            })
            .collect();
        assert_eq!(
            observed,
            [("index", "1"), ("selection", "1"), ("ignored", "1")],
            "{flag}: {calls}"
        );
    }
}

#[test]
fn git_selection_failures_stop_before_submission() {
    use std::os::unix::fs::{PermissionsExt, symlink};

    let fixture = Fixture::new();
    let root = fixture.path().join("checkout");
    let plain = fixture.path().join("plain");
    let denied = root.join("private-directory");
    fs::create_dir_all(&denied).unwrap();
    fs::create_dir(&plain).unwrap();
    git(&fixture, &root, &["init".as_ref()]);
    fs::write(root.join("note.md"), "eligible").unwrap();
    fs::write(plain.join("note.md"), "eligible without Git").unwrap();
    fs::write(plain.join(".gitignore"), "*.md\n").unwrap();

    enable(&fixture, fixture.path());
    let server = fixture.start();
    let config = client_config(&fixture, server.address, "local-token");
    let check = |command: &mut Command, cause| {
        let reply = result(command, 1);
        assert_eq!(reply["error"]["cause"], cause, "{reply}");
        assert!(!reply.to_string().contains("private-"), "{reply}");
    };
    let command = |target: &Path| cli(&fixture, &config, target, &["--no-wait"]);
    let ignore = root.join(".gitignore");
    fs::write(&ignore, "*.tmp\n").unwrap();
    let info = root.join(".git/info/exclude");
    for path in [&ignore, &info, &denied] {
        let old = path.metadata().unwrap().permissions();
        fs::set_permissions(path, fs::Permissions::from_mode(0o000)).unwrap();
        let reply = run::output(&mut command(&root));
        fs::set_permissions(path, old).unwrap();
        assert_eq!(reply.status.code(), Some(1), "{reply:?}");
        let data: Value = serde_json::from_slice(&reply.stdout).unwrap();
        assert_eq!(data["error"]["cause"], "git_selection_failed", "{data}");
        assert!(!data.to_string().contains("private-"), "{data}");
    }

    fs::rename(&ignore, root.join("real-ignore")).unwrap();
    symlink("real-ignore", &ignore).unwrap();
    check(&mut command(&root), "git_selection_failed");
    fs::remove_file(&ignore).unwrap();
    let metadata = root.join(".git");
    let index = metadata.join("index");
    fs::write(&index, "not an index").unwrap();
    check(&mut command(&root), "git_selection_failed");
    fs::remove_file(index).unwrap();
    let git_config = metadata.join("config");
    fs::write(&git_config, "[invalid\n").unwrap();
    check(&mut command(&root), "git_selection_failed");
    fs::rename(&metadata, root.join("hidden-metadata")).unwrap();
    fs::write(&metadata, "gitdir: private-missing\n").unwrap();
    check(&mut command(&root), "git_selection_failed");
    fs::remove_file(&metadata).unwrap();
    fs::rename(root.join("hidden-metadata"), &metadata).unwrap();
    check(command(&root).env("PATH", &plain), "git_unavailable");
    let bin = fixture.path().join("bin");
    fs::create_dir(&bin).unwrap();
    let silent_git = bin.join("git");
    fs::write(&silent_git, "#!/bin/sh\nexit 1\n").unwrap();
    fs::set_permissions(&silent_git, fs::Permissions::from_mode(0o700)).unwrap();
    check(command(&root).env("PATH", &bin), "git_selection_failed");

    assert_no_jobs(&fixture);
    let reply = result(command(&plain).env("PATH", &plain), 3);
    assert_eq!(
        reply["jobs"][0]["path"],
        json!(plain.join("note.md").canonicalize().unwrap())
    );
}

#[test]
fn directly_named_directory_link_is_ingested_only_if_approved() {
    use std::os::unix::fs::symlink;

    let fixture = Fixture::new();
    let directory = fixture.path().join("directory");
    let link = fixture.path().join("link");
    let note = directory.join("note.md");
    fs::create_dir(&directory).unwrap();
    fs::write(&note, "selected through a link").unwrap();
    symlink(&directory, &link).unwrap();
    enable(&fixture, &link);
    let server = fixture.start();
    let config = client_config(&fixture, server.address, "local-token");
    for name in ["link", "link/", "link/."] {
        let reply = result(
            &mut cli(
                &fixture,
                &config,
                &fixture.path().join(name),
                &["--no-wait"],
            ),
            3,
        );
        assert_eq!(reply["discovered"], 1);
        assert_eq!(reply["excluded"], 0);
        assert_eq!(reply["jobs"].as_array().unwrap().len(), 1);
        assert_eq!(
            reply["jobs"][0]["path"],
            json!(note.canonicalize().unwrap())
        );
    }

    let outside = fixture.path().join("outside");
    fs::create_dir(&outside).unwrap();
    fs::write(outside.join("outside.md"), "not approved").unwrap();
    symlink(&outside, directory.join("outside")).unwrap();
    let reply = result(
        &mut cli(
            &fixture,
            &config,
            &directory.join("outside"),
            &["--no-wait"],
        ),
        1,
    );
    assert_eq!(reply["error"]["cause"], "path_outside_approved_roots");

    symlink(&note, directory.join("file-link.md")).unwrap();
    symlink("missing.md", directory.join("dangling.md")).unwrap();
    for name in ["file-link.md", "dangling.md"] {
        let reply = result(
            &mut cli(&fixture, &config, &directory.join(name), &["--no-wait"]),
            1,
        );
        assert_eq!(reply["excluded"], 1);
        assert_eq!(reply["jobs"], json!([]));
    }
    let db = rusqlite::Connection::open(&fixture.vault).unwrap();
    assert_eq!(
        db.query_row("SELECT count(*) FROM jobs", [], |row| row.get::<_, u64>(0))
            .unwrap(),
        3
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
fn secondary_token_configuration_fails_safely_and_available_roots_work() {
    let fixture = Fixture::new();
    let config = fixture.path().join("server.toml");
    let base = fs::read_to_string(&config).unwrap();
    let root = fixture.path().join("approved");
    let missing = fixture.path().join("private-unavailable-root");
    fs::create_dir(&root).unwrap();
    let note = root.join("note.md");
    fs::write(&note, "eligible").unwrap();
    let set = |token: &str| {
        fs::write(
            &config,
            format!(
                "{base}\n[server_paths]\nroots=['{}','{}']\n{token}\n",
                missing.display(),
                root.display(),
            ),
        )
        .unwrap();
    };
    const ENV: &str = "LUGGAGE_TEST_SECOND_TOKEN";
    let env = format!("token_env='{ENV}'");
    let missing_file = format!(
        "token_file='{}'",
        fixture.path().join("private-missing-token").display()
    );
    for (fields, cause) in [
        ("", "expected_one_token_reference"),
        (env.as_str(), "token_env_unavailable"),
        (
            &format!("{env}\n{missing_file}"),
            "expected_one_token_reference",
        ),
        (missing_file.as_str(), "token_file_unreadable"),
    ] {
        set(fields);
        let output = run::output(fixture.command().env_remove(ENV));
        assert_eq!(output.status.code(), Some(1), "{output:?}");
        let stderr = String::from_utf8(output.stderr).unwrap();
        let logs: Vec<_> = stderr.lines().map(str::to_owned).collect();
        let events: Vec<_> = crate::support::foreground_failures(&logs).collect();
        assert_eq!(events.len(), 1, "{stderr}");
        assert_eq!(events[0]["code"], "configuration_failed", "{stderr}");
        assert_eq!(events[0]["cause"], cause, "{stderr}");
        assert!(!stderr.contains("private-"), "{stderr}");
    }
    set(&env);
    let server = Fixture::start_with(fixture.command().env(ENV, LOCAL));
    assert_eq!(
        local_tool(
            &server,
            json!({"request_id":"note","path":note,"dry_run":true})
        )["change"],
        "new"
    );
    let invalid = local_tool(&server, json!({"request_id":"private invalid","path":note}));
    assert_eq!(invalid["error"]["cause"], "invalid_request_id");
    assert_eq!(invalid["error"]["effect"], "not_applied");
    crate::support::assert_attributed(&server.stop_and_logs(), &[invalid["error"].clone()]);
}

#[test]
fn failed_preview_query_is_not_applied_or_leaked() {
    let fixture = Fixture::new();
    let root = fixture.path().join("approved");
    fs::create_dir(&root).unwrap();
    let note = root.join("private-note.md");
    fs::write(&note, "eligible").unwrap();
    enable(&fixture, &root);
    let server = fixture.start();
    let db = rusqlite::Connection::open(&fixture.vault).unwrap();
    db.execute_batch("ALTER TABLE sources RENAME TO private_missing_sources")
        .unwrap();
    let config = client_config(&fixture, server.address, "local-token");
    let reply = result(&mut cli(&fixture, &config, &note, &["--dry-run"]), 1);
    let error = &reply["error"];
    assert_eq!(error["code"], "storage_failed", "{reply}");
    assert_eq!(error["cause"], "storage_other");
    assert_eq!(error["effect"], "not_applied");
    for table in ["jobs", "workflow_status"] {
        assert_eq!(
            db.query_row(&format!("SELECT count(*) FROM {table}"), [], |row| row
                .get::<_, u64>(0))
                .unwrap(),
            0
        );
    }
    crate::support::assert_attributed(&server.stop_and_logs(), std::slice::from_ref(error));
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
    symlink("private-extension.txt", root.join("private-type-link.md")).unwrap();
    fs::write(root.join("private-\nkey.md"), "not taken").unwrap();
    let mut deep = root.canonicalize().unwrap();
    while deep.as_os_str().len() < 810 {
        deep.push("x".repeat(200));
    }
    fs::create_dir_all(&deep).unwrap();
    let overlong_key = deep.join(format!("{}.md", "x".repeat(1018 - deep.as_os_str().len())));
    fs::write(&overlong_key, "not taken").unwrap();
    let max_size = root.join("exact.md");
    fs::File::create(&max_size)
        .unwrap()
        .set_len(32 * 1024 * 1024)
        .unwrap();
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
    assert_eq!(
        local_tool(
            &server,
            json!({"request_id":"exact","path":max_size,"dry_run":true})
        )["change"],
        "new"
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
            root.join("private-type-link.md"),
            "invalid_request",
            "unsupported_path_extension",
        ),
        (
            root.join("private-\nkey.md"),
            "invalid_request",
            "invalid_source_key",
        ),
        (overlong_key, "invalid_request", "invalid_source_key"),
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
fn named_directory_link_with_unsearchable_parent_is_unresolvable() {
    use std::os::unix::fs::{PermissionsExt, symlink};

    let fixture = Fixture::new();
    let denied = fixture.path().join("denied");
    let directory = denied.join("notes");
    fs::create_dir_all(&directory).unwrap();
    fs::write(directory.join("note.md"), "eligible").unwrap();
    let link = fixture.path().join("notes-link");
    symlink(&directory, &link).unwrap();

    enable(&fixture, fixture.path());
    let server = Fixture::start_with(fixture.command().env("HOME", fixture.path()));
    let config = client_config(&fixture, server.address, "local-token");
    let mut command = cli(&fixture, &config, &link, &["--dry-run"]);

    let old = denied.metadata().unwrap().permissions();
    fs::set_permissions(&denied, fs::Permissions::from_mode(0o000)).unwrap();
    let output = run::output(&mut command);
    fs::set_permissions(&denied, old).unwrap();
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let reply: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(reply["error"]["cause"], "path_unresolvable", "{reply}");

    let reply = result(&mut command, 0);
    assert_eq!(reply["new"], 1, "{reply}");
    assert_eq!(reply["excluded"], 0, "{reply}");
    assert_no_jobs(&fixture);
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
