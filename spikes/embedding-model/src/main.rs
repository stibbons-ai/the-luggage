mod corpus;

fn main() {}

#[cfg(test)]
mod tests {
    use super::corpus::{Category, Lang, load};
    use regex::Regex;
    use std::collections::{BTreeMap, HashSet};

    #[test]
    fn synthetic_corpus_has_judgments_in_each_direction_and_no_contact_data() {
        let (memories, queries) = load().unwrap();
        let by_id: BTreeMap<_, _> = memories.iter().map(|m| (m.id.as_str(), m)).collect();
        assert_eq!(by_id.len(), memories.len(), "duplicate memory ID");
        assert!(memories.len() >= 150);
        let private = Regex::new(
            r"(?ix) [\w.+-]+@[\w.-]+\.[a-z]{2,} | https?://[^\s]+ | (?:^|\W)(?:\d{1,3}\.){3}\d{1,3}(?:$|\W) | (?:^|\s)(?:~/|/(?:Users|home)/|[a-z]:\\Users\\) | (?:^|\W)(?:\+?\d[ ().-]*){8,}\d(?:$|\W)",
        )
        .unwrap();
        for (id, text) in memories
            .iter()
            .map(|m| (&m.id, &m.text))
            .chain(queries.iter().map(|q| (&q.id, &q.text)))
        {
            assert!(!text.trim().is_empty(), "{id}: empty text");
            assert!(!private.is_match(text), "{id}: contact or host data");
        }
        let mut ids = HashSet::new();
        let mut counts = BTreeMap::new();
        for q in &queries {
            assert!(ids.insert(&q.id), "{}: duplicate query ID", q.id);
            let (query_lang, answer_lang) = match q.category {
                Category::ExactTerm | Category::Paraphrase => (q.lang, q.lang),
                Category::DeToEn => (Lang::De, Lang::En),
                Category::EnToDe => (Lang::En, Lang::De),
            };
            assert_eq!(q.lang, query_lang, "{}: wrong query language", q.id);
            assert!(!q.relevant.is_empty(), "{}: no judgments", q.id);
            let mut answers = HashSet::new();
            for id in &q.relevant {
                assert!(answers.insert(id), "{}: duplicate judgment", q.id);
                let m = by_id
                    .get(id.as_str())
                    .unwrap_or_else(|| panic!("{}: missing memory {id}", q.id));
                assert_eq!(m.lang, answer_lang, "{}: wrong answer language", q.id);
                if q.category == Category::ExactTerm {
                    assert!(
                        m.text.split('`').skip(1).step_by(2).any(|term| q
                            .text
                            .split(|c: char| !c.is_ascii_alphanumeric() && !"_-=".contains(c))
                            .any(|word| word == term)),
                        "{}: no shared literal identifier in {id}",
                        q.id
                    );
                }
            }
            *counts.entry((q.category, q.lang)).or_insert(0) += 1;
        }
        for cat in [Category::ExactTerm, Category::Paraphrase] {
            assert!(counts[&(cat, Lang::De)] >= 15);
            assert_eq!(counts[&(cat, Lang::De)], counts[&(cat, Lang::En)]);
        }
        assert!(counts[&(Category::DeToEn, Lang::De)] >= 30);
        assert!(counts[&(Category::EnToDe, Lang::En)] >= 30);
    }
}
