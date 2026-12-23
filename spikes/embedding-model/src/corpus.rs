use serde::{Deserialize, Serialize, de::DeserializeOwned};

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(rename_all = "snake_case")]
pub enum Lang {
    De,
    En,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Category {
    ExactTerm,
    Paraphrase,
    DeToEn,
    EnToDe,
}

impl Category {
    pub const ALL: [Self; 4] = [
        Self::ExactTerm,
        Self::Paraphrase,
        Self::DeToEn,
        Self::EnToDe,
    ];
}

#[derive(Deserialize)]
pub struct Memory {
    pub id: String,
    #[cfg_attr(not(test), allow(dead_code))]
    pub lang: Lang,
    pub text: String,
}

#[derive(Deserialize)]
pub struct Query {
    pub id: String,
    pub category: Category,
    #[cfg_attr(not(test), allow(dead_code))]
    pub lang: Lang,
    pub text: String,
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
