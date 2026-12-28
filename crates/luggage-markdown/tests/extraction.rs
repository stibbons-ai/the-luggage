use luggage_application::MemoryExtractor;
use luggage_markdown::Markdown;

#[test]
fn extracts_only_top_level_commonmark_sections_verbatim() {
    let preamble = "Intro\r\n\r\n> # Quote\r\n\r\n- # List\r\n\r\n```md\r\n# Fence\r\n```\r\n\r\n<div>\r\n# HTML\r\n</div>\r\n\r\n";
    let atx = "  # *One* &amp; `code`\r\noriginal\r\n\r\n";
    let setext = "[Two](https://example.test)\r\n===\r\nsecond\r\n";
    let original = format!("{preamble}{atx}{setext}");
    let actual = Markdown.extract(&original);
    assert_eq!(
        actual
            .iter()
            .map(|m| (m.heading.as_deref(), m.text))
            .collect::<Vec<_>>(),
        [
            (None, preamble),
            (Some("One & code"), atx),
            (Some("Two"), setext)
        ]
    );
    for input in ["", " \t\r\n\n"] {
        assert!(Markdown.extract(input).is_empty());
    }
    let plain = "  ordinary text\n";
    assert_eq!(Markdown.extract(plain)[0].text, plain);
    assert_eq!(Markdown.extract(plain)[0].heading, None);
}
