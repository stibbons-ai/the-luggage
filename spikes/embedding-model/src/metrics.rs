use serde::Serialize;

pub struct Ranker<'a> {
    documents: &'a [Vec<f32>],
    norms: Vec<f64>,
}

fn dot(a: &[f32], b: &[f32]) -> f64 {
    a.iter()
        .zip(b)
        .map(|(&x, &y)| f64::from(x) * f64::from(y))
        .sum()
}

impl<'a> Ranker<'a> {
    pub fn new(documents: &'a [Vec<f32>]) -> Self {
        let norms = documents.iter().map(|d| dot(d, d).sqrt()).collect();
        Self { documents, norms }
    }

    pub fn rank(&self, query: &[f32]) -> Vec<usize> {
        // The query norm is positive and constant across documents, so it cannot change the ranking.
        let mut scores: Vec<_> = self
            .documents
            .iter()
            .zip(&self.norms)
            .enumerate()
            .map(|(i, (document, norm))| (i, dot(query, document) / norm))
            .collect();
        scores.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
        scores.into_iter().map(|(i, _)| i).collect()
    }
}

#[derive(Clone, Copy, Serialize)]
pub struct Score {
    pub recall_1: f64,
    pub recall_5: f64,
    pub mrr_10: f64,
}

pub fn score(ranks: &[usize], relevant: &[usize]) -> Score {
    let recall = |k| {
        ranks
            .iter()
            .take(k)
            .filter(|id| relevant.contains(id))
            .count() as f64
            / relevant.len() as f64
    };
    Score {
        recall_1: recall(1),
        recall_5: recall(5),
        mrr_10: ranks
            .iter()
            .take(10)
            .position(|id| relevant.contains(id))
            .map_or(0., |position| 1. / (position + 1) as f64),
    }
}

pub fn mean(scores: impl Iterator<Item = Score>) -> Score {
    let mut total = Score {
        recall_1: 0.,
        recall_5: 0.,
        mrr_10: 0.,
    };
    let mut n = 0;
    for score in scores {
        total.recall_1 += score.recall_1;
        total.recall_5 += score.recall_5;
        total.mrr_10 += score.mrr_10;
        n += 1;
    }
    Score {
        recall_1: total.recall_1 / n as f64,
        recall_5: total.recall_5 / n as f64,
        mrr_10: total.mrr_10 / n as f64,
    }
}

pub const BOOTSTRAP_DRAWS: usize = 10_000;
pub const BOOTSTRAP_SEED: u64 = 0x3271_da39_b414_c493;

pub fn paired_interval(differences: &[Vec<f64>]) -> [f64; 2] {
    let mut state = BOOTSTRAP_SEED;
    let mut draw = |len| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state as usize % len
    };
    let mut means = Vec::with_capacity(BOOTSTRAP_DRAWS);
    for _ in 0..BOOTSTRAP_DRAWS {
        let macro_difference = differences
            .iter()
            .map(|category| {
                (0..category.len())
                    .map(|_| category[draw(category.len())])
                    .sum::<f64>()
                    / category.len() as f64
            })
            .sum::<f64>()
            / differences.len() as f64;
        means.push(macro_difference);
    }
    means.sort_by(f64::total_cmp);
    [means[249], means[9749]]
}
