use luggage_application::MemoryExtractor;
use luggage_domain::{Memory, SourceKey, SourceType};
use pulldown_cmark::{Event, Parser, Tag, TagEnd};

pub struct Markdown;

fn section(text: &str, heading: Option<String>) -> Option<Memory<'_>> {
    (!text.trim().is_empty()).then_some(Memory {
        text: text.into(),
        heading,
    })
}

impl MemoryExtractor for Markdown {
    fn extract<'a>(
        &self,
        original: &'a str,
        _: SourceType,
        _: &SourceKey,
    ) -> Box<dyn Iterator<Item = Memory<'a>> + 'a> {
        let (mut depth, mut start, mut heading) = (0, 0, None::<String>);
        let mut in_heading = false;
        let markdown = original.strip_prefix('\u{feff}').unwrap_or(original);
        let prefix = original.len() - markdown.len();
        let mut events = Parser::new(markdown).into_offset_iter();
        Box::new(std::iter::from_fn(move || {
            for (event, range) in events.by_ref() {
                match event {
                    Event::Start(tag) if depth == 0 && matches!(tag, Tag::Heading { .. }) => {
                        // Include indentation before the opening marker in the new section.
                        let offset = original[..prefix + range.start]
                            .rfind(['\n', '\r'])
                            .map_or(0, |i| i + 1);
                        let text = &original[start..offset];
                        let previous = heading.replace(String::new());
                        start = offset;
                        in_heading = true;
                        depth += 1;
                        if let Some(memory) = section(text, previous) {
                            return Some(memory);
                        }
                    }
                    Event::Start(_) => depth += 1,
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
            section(
                &original[std::mem::replace(&mut start, original.len())..],
                heading.take(),
            )
        }))
    }
}
