use luggage_domain::{JobId, RequestId, SourceKey, VaultName};

#[test]
fn identifiers_accept_only_1_to_128_visible_ascii_bytes() {
    for (value, valid) in [
        (String::new(), false),
        ("a".into(), true),
        ("!~".into(), true),
        ("a".repeat(128), true),
        ("a".repeat(129), false),
        ("a b".into(), false),
        ("a\u{7f}".into(), false),
        ("é".into(), false),
    ] {
        assert_eq!(RequestId::new(value.clone()).is_some(), valid, "{value:?}");
        assert_eq!(JobId::new(value.clone()).is_some(), valid, "{value:?}");
    }
}

#[test]
fn source_keys_and_vault_names_are_bounded_in_bytes_and_refuse_controls() {
    for (value, key, vault) in [
        (String::new(), false, false),
        (" ".into(), true, false),
        ("Grüße".into(), true, true),
        ("a\nb".into(), false, false),
        ("a\u{85}b".into(), false, false),
        ("a".repeat(128), true, true),
        ("a".repeat(129), true, false),
        ("é".repeat(64), true, true),
        ("é".repeat(65), true, false),
        ("a".repeat(1024), true, false),
        ("a".repeat(1025), false, false),
        ("é".repeat(512), true, false),
        ("é".repeat(513), false, false),
    ] {
        assert_eq!(SourceKey::new(value.clone()).is_some(), key, "{value:?}");
        assert_eq!(VaultName::new(value.clone()).is_some(), vault, "{value:?}");
    }
}
