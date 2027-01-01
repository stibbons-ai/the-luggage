use luggage_application::MemoryExtractor;
use luggage_domain::{Memory, SourceKey, SourceType};
use pulldown_cmark::{Event, Parser, Tag, TagEnd};

pub struct Markdown;

impl MemoryExtractor for Markdown {
    fn extract<'a>(&self, original: &'a str, _: SourceType, _: &SourceKey) -> Vec<Memory<'a>> {
        let mut sections = Vec::new();
        let (mut depth, mut start, mut heading) = (0, 0, None::<String>);
        let mut in_heading = false;
        let mut push = |text: &'a str, heading| {
            if !text.trim().is_empty() {
                sections.push(Memory {
                    text: text.into(),
                    heading,
                });
            }
        };
        let markdown = original.strip_prefix('\u{feff}').unwrap_or(original);
        let prefix = original.len() - markdown.len();
        for (event, range) in Parser::new(markdown).into_offset_iter() {
            match event {
                Event::Start(tag) => {
                    if depth == 0 && matches!(tag, Tag::Heading { .. }) {
                        // Include indentation before the opening marker in the new section.
                        let offset = original[..prefix + range.start]
                            .rfind(['\n', '\r'])
                            .map_or(0, |i| i + 1);
                        push(&original[start..offset], heading.replace(String::new()));
                        start = offset;
                        in_heading = true;
                    }
                    depth += 1;
                }
                Event::End(tag) => {
                    depth -= 1;
                    if depth == 0 && matches!(tag, TagEnd::Heading(_)) {
                        in_heading = false;
                    }
                }
                Event::Text(text) | Event::Code(text) if in_heading => {
                    heading.as_mut().expect("open heading").push_str(&text);
                }
                Event::SoftBreak | Event::HardBreak if in_heading => {
                    heading.as_mut().expect("open heading").push(' ');
                }
                _ => (),
            }
        }
        push(&original[start..], heading);
        sections
    }
}
