use std::{borrow::Cow, fmt, marker::PhantomData};

use luggage_application::{
    MemoryExtractor, RecognizedSession, SessionRecognitionError, SessionRecognizer,
};
use luggage_domain::{Memory, SourceKey, SourceType};
use serde::{
    Deserialize, Deserializer,
    de::{
        DeserializeSeed, MapAccess, SeqAccess, Visitor,
        value::{BorrowedStrDeserializer, MapAccessDeserializer, StringDeserializer},
    },
};
use serde_json::value::RawValue;

pub struct Session;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Record<'a> {
    #[serde(rename = "type", borrow)]
    kind: Cow<'a, str>,
    #[serde(borrow)]
    id: Option<&'a RawValue>,
    #[serde(borrow)]
    version: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "present")]
    session_id: Option<&'a RawValue>,
    #[serde(borrow)]
    agent_id: Option<&'a RawValue>,
    #[serde(borrow)]
    is_sidechain: Option<&'a RawValue>,
    #[serde(borrow)]
    message: Option<&'a RawValue>,
    #[serde(borrow)]
    is_meta: Option<&'a RawValue>,
    #[serde(borrow)]
    is_compact_summary: Option<&'a RawValue>,
    #[serde(borrow)]
    synthetic: Option<&'a RawValue>,
}

fn present<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<&'de RawValue>, D::Error> {
    Deserialize::deserialize(d).map(Some)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Message<'a> {
    #[serde(borrow)]
    role: Cow<'a, str>,
    #[serde(borrow)]
    content: Option<&'a RawValue>,
    #[serde(borrow)]
    model: Option<&'a RawValue>,
    #[serde(borrow)]
    is_meta: Option<&'a RawValue>,
    #[serde(borrow)]
    is_compact_summary: Option<&'a RawValue>,
    #[serde(borrow)]
    synthetic: Option<&'a RawValue>,
}

// Parse extraction-only metadata separately so malformed metadata cannot affect recognition.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Attachment<'a> {
    #[serde(rename = "type", borrow)]
    kind: Option<&'a RawValue>,
    #[serde(borrow)]
    command_mode: Option<&'a RawValue>,
    #[serde(borrow)]
    origin: Option<&'a RawValue>,
    #[serde(borrow)]
    prompt: Option<&'a RawValue>,
    #[serde(borrow)]
    is_meta: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct Origin<'a> {
    #[serde(borrow)]
    kind: Cow<'a, str>,
}

fn has_origin(origin: Option<&RawValue>, kind: &str) -> bool {
    origin
        .and_then(|value| object::<Origin<'_>>(value.get()))
        .is_some_and(|origin| origin.kind == kind)
}

fn task_notification(line: &str) -> bool {
    #[derive(Deserialize)]
    struct UserOrigin<'a> {
        #[serde(borrow)]
        origin: Option<&'a RawValue>,
    }
    has_origin(
        object::<UserOrigin<'_>>(line).and_then(|record| record.origin),
        "task-notification",
    )
}

fn queued_prompt(line: &str) -> Option<&RawValue> {
    #[derive(Deserialize)]
    struct QueuedRecord<'a> {
        #[serde(borrow)]
        attachment: Option<&'a RawValue>,
    }
    let record: QueuedRecord<'_> = object(line)?;
    let attachment: Attachment<'_> = object(record.attachment?.get())?;
    if attachment.kind.and_then(string).as_deref() == Some("queued_command")
        && attachment.command_mode.and_then(string).as_deref() == Some("prompt")
        && has_origin(attachment.origin, "human")
        && !enabled(attachment.is_meta)
    {
        attachment.prompt
    } else {
        None
    }
}

#[derive(Deserialize)]
struct Block<'a> {
    #[serde(rename = "type", borrow)]
    kind: Option<Cow<'a, str>>,
    #[serde(borrow)]
    text: Option<&'a RawValue>,
}

#[derive(Clone, Copy)]
enum Format {
    Omp,
    Claude,
}

fn object<'a, T: Deserialize<'a>>(value: &'a str) -> Option<T> {
    if !value.trim_start().starts_with('{') {
        return None;
    }
    serde_json::from_str(value).ok().or_else(|| {
        // serde's ordinary key decoder rejects lone surrogates even in ignored names.
        let mut d = serde_json::Deserializer::from_str(value);
        let object = d.deserialize_map(RawKeys(PhantomData)).ok()?;
        d.end().ok()?;
        Some(object)
    })
}

struct RawKeys<T>(PhantomData<T>);

impl<'de, T: Deserialize<'de>> Visitor<'de> for RawKeys<T> {
    type Value = T;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a JSON object")
    }

    fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<T, A::Error> {
        T::deserialize(MapAccessDeserializer::new(TolerantKeys(map)))
    }
}

struct TolerantKeys<A>(A);

impl<'de, A: MapAccess<'de>> MapAccess<'de> for TolerantKeys<A> {
    type Error = A::Error;

    fn next_key_seed<K: DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> Result<Option<K::Value>, A::Error> {
        let Some(key) = self.0.next_key::<&RawValue>()? else {
            return Ok(None);
        };
        match string(key) {
            None => seed.deserialize(BorrowedStrDeserializer::new("")),
            Some(Cow::Borrowed(key)) => seed.deserialize(BorrowedStrDeserializer::new(key)),
            Some(Cow::Owned(key)) => seed.deserialize(StringDeserializer::new(key)),
        }
        .map(Some)
    }

    fn next_value_seed<V: DeserializeSeed<'de>>(&mut self, seed: V) -> Result<V::Value, A::Error> {
        self.0.next_value_seed(seed)
    }
}

fn enabled(value: Option<&RawValue>) -> bool {
    value.is_some_and(|value| value.get() == "true")
}

#[derive(Deserialize)]
struct JsonString<'a>(#[serde(borrow)] Cow<'a, str>);

fn string(value: &RawValue) -> Option<Cow<'_, str>> {
    serde_json::from_str::<JsonString<'_>>(value.get())
        .ok()
        .map(|text| text.0)
}

fn id(value: Option<&RawValue>) -> Option<Cow<'_, str>> {
    string(value?).filter(|value| !value.is_empty())
}

fn message<'a>(record: &Record<'a>, format: Format) -> Option<Option<Message<'a>>> {
    let message = match format {
        Format::Omp if record.kind == "message" => {
            let message: Message<'_> = object(record.message?.get())?;
            if !matches!(message.role.as_ref(), "user" | "assistant") {
                return Some(None);
            }
            message
        }
        Format::Claude if matches!(record.kind.as_ref(), "user" | "assistant") => {
            let message: Message<'_> = object(record.message?.get())?;
            if message.role != record.kind {
                return None;
            }
            message
        }
        _ => return Some(None),
    };
    Some(Some(message))
}

// RawValue validates the JSON escape syntax but does not require paired surrogates.
fn decoded_text(value: &RawValue) -> Cow<'_, str> {
    if let Some(text) = string(value) {
        return text;
    }
    let unit = |text: &str| u16::from_str_radix(text.strip_prefix("\\u")?.get(..4)?, 16).ok();
    let mut raw = value.get();
    let mut repaired = String::new();
    while let Some(at) = raw.find('\\') {
        repaired.push_str(&raw[..at]);
        raw = &raw[at..];
        let len = match unit(raw) {
            Some(0xd800..=0xdbff) if matches!(unit(&raw[6..]), Some(0xdc00..=0xdfff)) => 12,
            Some(0xd800..=0xdfff) => {
                repaired.push('�');
                raw = &raw[6..];
                continue;
            }
            Some(_) => 6,
            None => 2,
        };
        repaired.push_str(&raw[..len]);
        raw = &raw[len..];
    }
    repaired.push_str(raw);
    Cow::Owned(
        serde_json::from_str(&repaired).expect("validated JSON string with repaired surrogates"),
    )
}

struct TextBlocks<F>(F);

impl<'de, F: FnMut(&'de RawValue) -> Option<()>> Visitor<'de> for TextBlocks<F> {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("an array of content blocks")
    }

    fn visit_seq<A: SeqAccess<'de>>(mut self, mut seq: A) -> Result<(), A::Error> {
        while let Some(item) = seq.next_element::<&RawValue>()? {
            if !item.get().starts_with('{') {
                continue;
            }
            let block = object::<Block<'_>>(item.get())
                .ok_or_else(|| serde::de::Error::custom("invalid content block"))?;
            if block.kind.as_deref() == Some("text") {
                block
                    .text
                    .and_then(&mut self.0)
                    .ok_or_else(|| serde::de::Error::custom("invalid text block"))?;
            }
        }
        Ok(())
    }
}

fn text<'a>(content: Option<&'a RawValue>, extract: bool) -> Option<Option<Cow<'a, str>>> {
    let mut combined: Option<Cow<'_, str>> = None;
    let mut append = |value: &'a RawValue| {
        if !value.get().starts_with('"') {
            return None;
        }
        if extract {
            let value = decoded_text(value);
            if let Some(combined) = &mut combined {
                let combined = combined.to_mut();
                combined.push_str("\n\n");
                combined.push_str(&value);
            } else {
                combined = Some(value);
            }
        }
        Some(())
    };
    let content = content?;
    match content.get().as_bytes().first()? {
        b'"' => append(content)?,
        b'[' => {
            let mut parser = serde_json::Deserializer::from_str(content.get());
            parser.deserialize_seq(TextBlocks(append)).ok()?;
            parser.end().ok()?;
        }
        _ => return None,
    }
    Some(combined.filter(|value| !value.trim().is_empty()))
}

fn recognize(original: &str, require_message: bool) -> Option<RecognizedSession> {
    let records = || original.split_terminator('\n').map(object::<Record<'_>>);
    let mut iter = records();
    let first = iter.next()??;
    let head_len = if first.kind == "title" {
        original.find('\n')? + 1
    } else {
        0
    };
    let header = if head_len == 0 { first } else { iter.next()?? };
    if header.kind == "session" {
        if header.version?.get() != "3" {
            return None;
        }
        let key = SourceKey::new(format!("omp:{}", id(header.id)?))?;
        let mut has_message = false;
        for record in iter {
            let record = record?;
            if record.kind == "session" {
                return None;
            }
            if let Some(message) = message(&record, Format::Omp)? {
                text(message.content, false)?;
                has_message = true;
            }
        }
        return (!require_message || has_message).then_some(RecognizedSession { key, head_len });
    }

    let mut session = None;
    let mut first_message = None;
    for record in records() {
        let record = record?;
        if let Some(value) = record.session_id {
            let current = id(Some(value))?;
            match &session {
                Some(known) if *known != current => return None,
                Some(_) => (),
                None => session = Some(current),
            }
        }
        if let Some(message) = message(&record, Format::Claude)? {
            record.session_id?;
            if first_message.is_none() {
                first_message = Some(if enabled(record.is_sidechain) {
                    Some(id(record.agent_id)?)
                } else {
                    None
                });
            }
            if let Some(Some(agent)) = &first_message
                && id(record.agent_id).as_ref() != Some(agent)
            {
                return None;
            }
            text(message.content, false)?;
        }
    }
    let session = session.filter(|id| !id.contains(':'))?;
    let key = match first_message? {
        Some(agent) => format!("claude-code:{session}:{agent}"),
        None => format!("claude-code:{session}"),
    };
    Some(RecognizedSession {
        key: SourceKey::new(key)?,
        head_len: 0,
    })
}

impl SessionRecognizer for Session {
    fn recognize(&self, original: &str) -> Result<RecognizedSession, SessionRecognitionError> {
        if !original.is_empty() && !original.ends_with('\n') {
            // A header alone does not establish that an unfinished file is a session.
            let recognized = recognize(original, true).is_some()
                || original
                    .rfind('\n')
                    .is_some_and(|end| recognize(&original[..=end], true).is_some());
            return Err(if recognized {
                SessionRecognitionError::IncompleteRecord
            } else {
                SessionRecognitionError::UnsupportedFormat
            });
        }
        recognize(original, false).ok_or(SessionRecognitionError::UnsupportedFormat)
    }
}

impl MemoryExtractor for Session {
    fn extract<'a>(&self, original: &'a str, _: SourceType, key: &SourceKey) -> Vec<Memory<'a>> {
        let format = if key.as_str().starts_with("omp:") {
            Format::Omp
        } else {
            Format::Claude
        };
        original
            .split_terminator('\n')
            .filter_map(|line| {
                let record: Record<'_> = object(line).expect("recognized session record");
                if [record.is_meta, record.is_compact_summary, record.synthetic]
                    .into_iter()
                    .any(enabled)
                {
                    return None;
                }
                let text = if matches!(format, Format::Claude) && record.kind == "attachment" {
                    text(queued_prompt(line), true)?
                } else {
                    let message = message(&record, format).expect("recognized message shape")?;
                    if [
                        message.is_meta,
                        message.is_compact_summary,
                        message.synthetic,
                    ]
                    .into_iter()
                    .any(enabled)
                        || matches!(format, Format::Claude)
                            && (message.model.and_then(string).as_deref() == Some("<synthetic>")
                                || record.kind == "user" && task_notification(line))
                    {
                        return None;
                    }
                    text(message.content, true).expect("recognized message content")
                }?;
                Some(Memory {
                    text,
                    heading: None,
                })
            })
            .collect()
    }
}
