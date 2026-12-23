use serde::{Deserialize, de::DeserializeOwned};

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(rename_all = "snake_case")]
pub enum Lang {
    De,
    En,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(rename_all = "snake_case")]
pub enum Category {
    ExactTerm,
    Paraphrase,
    DeToEn,
    EnToDe,
}

#[derive(Deserialize)]
pub struct Memory {
    #[cfg_attr(not(test), allow(dead_code))]
    pub id: String,
    #[cfg_attr(not(test), allow(dead_code))]
    pub lang: Lang,
    #[cfg_attr(not(test), allow(dead_code))]
    pub text: String,
}

#[derive(Deserialize)]
pub struct Query {
    #[cfg_attr(not(test), allow(dead_code))]
    pub id: String,
    #[cfg_attr(not(test), allow(dead_code))]
    pub category: Category,
    #[cfg_attr(not(test), allow(dead_code))]
    pub lang: Lang,
    #[cfg_attr(not(test), allow(dead_code))]
    pub text: String,
    #[cfg_attr(not(test), allow(dead_code))]
    pub relevant: Vec<String>,
}

pub fn load() -> serde_json::Result<(Vec<Memory>, Vec<Query>)> {
    fn jsonl<T: DeserializeOwned>(text: &str) -> serde_json::Result<Vec<T>> {
        text.lines().map(serde_json::from_str).collect()
    }
    Ok((
        jsonl(include_str!("../../../corpus/retrieval/v1/memories.jsonl"))?,
        jsonl(include_str!("../../../corpus/retrieval/v1/queries.jsonl"))?,
    ))
}
