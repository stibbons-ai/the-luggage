use std::collections::HashMap;

use luggage_domain::MemoryId;

pub trait Ranker {
    fn rank(&self, lexical: &[MemoryId], semantic: &[MemoryId]) -> Vec<MemoryId>;
}

pub struct ReciprocalRankFusion;

impl Ranker for ReciprocalRankFusion {
    fn rank(&self, lexical: &[MemoryId], semantic: &[MemoryId]) -> Vec<MemoryId> {
        let mut entries = Vec::with_capacity(lexical.len() + semantic.len());
        let mut indices = HashMap::with_capacity(entries.capacity());
        for (list, candidates) in [lexical, semantic].into_iter().enumerate() {
            let mut rank = 0;
            for id in candidates {
                let index = *indices.entry(*id).or_insert_with(|| {
                    let index = entries.len();
                    entries.push((*id, [(0, 1); 2], index));
                    index
                });
                let fraction = &mut entries[index].1[list];
                if fraction.0 == 0 {
                    rank += 1;
                    *fraction = (1_u128, 60 + rank);
                }
            }
        }
        let fuse = |[(a, b), (c, d)]: [(u128, u128); 2]| (a * d + c * b, b * d);
        entries.sort_unstable_by(|(_, a, i), (_, b, j)| {
            let (n, d) = fuse(*a);
            let (m, e) = fuse(*b);
            (m * d).cmp(&(n * e)).then_with(|| i.cmp(j))
        });
        entries.into_iter().map(|(id, _, _)| id).collect()
    }
}
