use std::process::Command;

#[test]
fn application_has_only_runtime_free_dependencies() {
    let output = Command::new(env!("CARGO"))
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .args([
            "tree",
            "--locked",
            "--package",
            "luggage-application",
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
    let tree = String::from_utf8(output.stdout).unwrap();
    let allowed = [
        "luggage-application",
        "luggage-domain",
        "sha2",
        "uuid",
        "block-buffer",
        "cfg-if",
        "cpufeatures",
        "crypto-common",
        "digest",
        "hybrid-array",
        "typenum",
        "getrandom",
        "libc",
        "r-efi",
    ];
    for package in tree
        .lines()
        .filter_map(|line| line.split_whitespace().next())
    {
        assert!(
            allowed.contains(&package),
            "unexpected application dependency: {package}\n{tree}"
        );
    }
}
