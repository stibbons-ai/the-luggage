use std::{borrow::Cow, collections::HashMap, sync::LazyLock};

use luggage_application::EmbedError;
use serde::Deserialize;
use tiktoken_rs::{CoreBPE, Rank};
use unicode_normalization::{UnicodeNormalization, is_nfc};

const JSON: &[u8] = include_bytes!("../assets/tokenizer.json");
static TOKENIZER: LazyLock<Result<CoreBPE, EmbedError>> = LazyLock::new(load);

pub(crate) fn count(input: &str) -> Result<usize, EmbedError> {
    // The regex engine can exhaust its backtracking stack on long whitespace runs.
    if input.len() > crate::MAX_TOKENIZER_INPUT_BYTES {
        return Err(EmbedError::Tokenizer);
    }
    let normalized = if is_nfc(input) {
        Cow::Borrowed(input)
    } else {
        Cow::Owned(input.nfc().collect::<String>())
    };
    let tokenizer = TOKENIZER.as_ref().map_err(|error| *error)?;
    // The pinned post-processor appends <|endoftext|>.
    Ok(tokenizer.encode_with_special_tokens(&normalized).len() + 1)
}

fn load() -> Result<CoreBPE, EmbedError> {
    #[derive(Deserialize)]
    struct Tokenizer {
        model: Model,
        added_tokens: Vec<AddedToken>,
        pre_tokenizer: PreTokenizer,
    }
    #[derive(Deserialize)]
    struct Model {
        vocab: HashMap<String, Rank>,
    }
    #[derive(Deserialize)]
    struct AddedToken {
        content: String,
        id: Rank,
    }
    #[derive(Deserialize)]
    struct PreTokenizer {
        pretokenizers: Vec<Split>,
    }
    #[derive(Deserialize)]
    struct Split {
        #[serde(rename = "type")]
        kind: String,
        pattern: Option<Pattern>,
    }
    #[derive(Deserialize)]
    enum Pattern {
        Regex(String),
    }

    let file: Tokenizer = serde_json::from_slice(JSON).map_err(|_| EmbedError::Tokenizer)?;
    let Some(Pattern::Regex(pattern)) = file
        .pre_tokenizer
        .pretokenizers
        .first()
        .filter(|split| split.kind == "Split")
        .and_then(|split| split.pattern.as_ref())
    else {
        return Err(EmbedError::Tokenizer);
    };

    // Invert the byte-to-Unicode alphabet used to serialize byte-level BPE ranks.
    let mut extended = 256;
    let alphabet: HashMap<_, _> = (0..=u8::MAX)
        .map(|byte| {
            let code = if matches!(byte, 0x21..=0x7e | 0xa1..=0xac | 0xae..=0xff) {
                u32::from(byte)
            } else {
                let code = extended;
                extended += 1;
                code
            };
            (code, byte)
        })
        .collect();
    let ranks = file
        .model
        .vocab
        .into_iter()
        .map(|(encoded, rank)| {
            let bytes = encoded
                .chars()
                .map(|c| {
                    alphabet
                        .get(&u32::from(c))
                        .copied()
                        .ok_or(EmbedError::Tokenizer)
                })
                .collect::<Result<Vec<_>, _>>()?;
            Ok((bytes, rank))
        })
        .collect::<Result<_, _>>()?;
    let special = file
        .added_tokens
        .into_iter()
        .map(|token| (token.content, token.id))
        .collect();
    CoreBPE::new(ranks, special, pattern).map_err(|_| EmbedError::Tokenizer)
}

#[cfg(test)]
mod tests {
    use sha2::{Digest, Sha256};

    #[test]
    fn tokenizer_matches_pinned_upstream_bytes() {
        assert_eq!(
            Sha256::digest(super::JSON).as_slice(),
            &[
                0x83, 0xcd, 0xf8, 0xc3, 0xa3, 0x4f, 0x68, 0x86, 0x23, 0x19, 0xcb, 0x18, 0x10, 0xee,
                0x7b, 0x1e, 0x2c, 0x0a, 0x44, 0xe0, 0x86, 0x4a, 0xe9, 0x30, 0x19, 0x4d, 0xdb, 0x76,
                0xbb, 0x7f, 0xeb, 0x8d,
            ]
        );
    }
}
