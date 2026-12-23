use std::process::Command;

#[test]
fn domain_has_only_allowed_dependencies() {
    let output = Command::new(env!("CARGO"))
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .args([
            "tree",
            "--locked",
            "--package",
            "luggage-domain",
            "--edges",
            "normal,build",
            "--all-features",
            "--target",
            "all",
            "--prefix",
            "none",
        ])
        .output()
        .expect("run cargo tree");
    assert!(
        output.status.success(),
        "cargo tree: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let tree = String::from_utf8(output.stdout).expect("UTF-8 dependency tree");
    // The selected workspace package itself is the only allowed package.
    let mut packages = tree.trim_end().lines();
    assert!(
        matches!(packages.next(), Some(root) if root.starts_with("luggage-domain v"))
            && packages.next().is_none(),
        "unexpected domain dependency tree:\n{tree}"
    );
}
