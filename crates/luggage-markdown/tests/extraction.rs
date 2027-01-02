use luggage_application::MemoryExtractor;
use luggage_domain::{Memory, SourceKey, SourceType};
use luggage_markdown::Markdown;

fn extract(original: &str) -> Vec<Memory<'_>> {
    Markdown
        .extract(
            original,
            SourceType::Markdown,
            &SourceKey::new("note".into()).unwrap(),
        )
        .collect()
}

#[test]
fn extracts_only_top_level_commonmark_sections_verbatim() {
    let preamble = "Intro\r\n\r\n> # Quote\r\n\r\n- # List\r\n\r\n```md\r\n# Fence\r\n```\r\n\r\n<div>\r\n# HTML\r\n</div>\r\n\r\n";
    let atx = "  # *One* &amp; `code`\r\noriginal\r\n\r\n";
    let setext = "[Two](https://example.test)\r\n===\r\nsecond\r\n";
    let original = format!("{preamble}{atx}{setext}");
    let actual = extract(&original);
    assert_eq!(
        actual
            .iter()
            .map(|m| (m.heading.as_deref(), m.text.as_ref()))
            .collect::<Vec<_>>(),
        [
            (None, preamble),
            (Some("One & code"), atx),
            (Some("Two"), setext)
        ]
    );
    for input in ["", " \t\r\n\n"] {
        assert!(extract(input).is_empty());
    }
    let plain = "  ordinary text\n";
    assert_eq!(extract(plain)[0].text, plain);
    assert_eq!(extract(plain)[0].heading, None);
}

#[test]
fn leading_bom_does_not_hide_the_first_heading_or_change_bytes() {
    for original in [
        "\u{feff}# First\ntext\n# Second\n",
        "\u{feff}First\n===\ntext\n# Second\n",
    ] {
        let sections = extract(original);
        assert_eq!(
            sections
                .iter()
                .map(|m| m.heading.as_deref())
                .collect::<Vec<_>>(),
            [Some("First"), Some("Second")]
        );
        assert_eq!(
            sections.iter().map(|m| m.text.as_ref()).collect::<String>(),
            original
        );
    }
}
