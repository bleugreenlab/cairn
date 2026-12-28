use super::vector;

const QUERY_PLANES: usize = 4;

const WORD_BITS: usize = u64::BITS as usize;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CodeShape {
    dims: usize,
    planes: usize,
    words: usize,
}

impl CodeShape {
    // WHY: measured on 170k live turn vectors cut to each width: the fewest bits per dimension
    // whose reranked shortlist keeps recall@10 at 0.9995 or better against exact cosine.
    pub(crate) fn new(dims: usize) -> Self {
        Self {
            dims,
            planes: match dims {
                0..512 => 4,
                512..1536 => 2,
                _ => 1,
            },
            words: dims.div_ceil(WORD_BITS),
        }
    }

    pub(crate) fn row_words(&self) -> usize {
        self.planes * self.words
    }

    fn levels_below_zero(&self) -> f32 {
        (1u32 << (self.planes - 1)) as f32
    }

    fn step(&self) -> f32 {
        let deviation = 1.0 / (self.dims.max(1) as f32).sqrt();
        match self.planes {
            1 => 1.0,
            2 => deviation,
            _ => 0.35 * deviation,
        }
    }

    pub(crate) fn encode(&self, embedding: &[f32], codes: &mut Vec<u64>) -> f32 {
        let below = self.levels_below_zero();
        let step = self.step();
        let start = codes.len();
        codes.resize(start + self.row_words(), 0);
        let row = &mut codes[start..];
        let mut alignment = 0.0;
        for (at, value) in vector::normalised(embedding).into_iter().enumerate() {
            let level = (value / step).floor().clamp(-below, below - 1.0);
            alignment += (level + 0.5) * value;
            let level = (level + below) as u64;
            for plane in 0..self.planes {
                row[plane * self.words + at / WORD_BITS] |=
                    ((level >> plane) & 1) << (at % WORD_BITS);
            }
        }
        if alignment > 0.0 {
            1.0 / alignment
        } else {
            0.0
        }
    }
}

pub(crate) struct CodedQuery {
    shape: CodeShape,
    planes: Vec<u64>,
    low: f32,
    step: f32,
    sum: f32,
}

impl CodedQuery {
    pub(crate) fn new(shape: CodeShape, query: &[f32]) -> Self {
        let query = vector::normalised(query);
        let low = query.iter().copied().fold(f32::INFINITY, f32::min);
        let high = query.iter().copied().fold(f32::NEG_INFINITY, f32::max);
        let step = (high - low) / ((1u32 << QUERY_PLANES) - 1) as f32;
        let mut planes = vec![0u64; QUERY_PLANES * shape.words];
        let mut sum = 0.0;
        for (at, value) in query.iter().enumerate() {
            let level = if step > 0.0 {
                ((value - low) / step).round() as u64
            } else {
                0
            };
            sum += level as f32;
            for plane in 0..QUERY_PLANES {
                planes[plane * shape.words + at / WORD_BITS] |=
                    ((level >> plane) & 1) << (at % WORD_BITS);
            }
        }
        Self {
            shape,
            planes,
            low,
            step,
            sum,
        }
    }

    pub(crate) fn estimates(&self, codes: &[u64], scales: &[f32], out: &mut Vec<f32>) {
        #[cfg(target_arch = "x86_64")]
        if std::arch::is_x86_feature_detected!("avx2")
            && std::arch::is_x86_feature_detected!("popcnt")
        {
            // SAFETY: both features were just detected on this processor.
            unsafe { self.estimates_avx2(codes, scales, out) };
            return;
        }
        self.estimates_portable(codes, scales, out);
    }

    // WHY: the x86-64 baseline has no popcount instruction, so the portable loop is compiled
    // again for the processors that do; aarch64 has one in its baseline.
    #[cfg(target_arch = "x86_64")]
    #[target_feature(enable = "avx2,popcnt")]
    unsafe fn estimates_avx2(&self, codes: &[u64], scales: &[f32], out: &mut Vec<f32>) {
        self.estimates_portable(codes, scales, out);
    }

    #[inline(always)]
    fn estimates_portable(&self, codes: &[u64], scales: &[f32], out: &mut Vec<f32>) {
        let CodeShape { dims, words, .. } = self.shape;
        let offset = self.shape.levels_below_zero() - 0.5;
        out.clear();
        out.extend(
            codes
                .chunks_exact(self.shape.row_words())
                .zip(scales)
                .map(|(row, scale)| {
                    let mut total = 0u32;
                    let mut cross = 0u32;
                    for (weight, row) in row.chunks_exact(words).enumerate() {
                        total += row.iter().map(|word| word.count_ones()).sum::<u32>() << weight;
                        for (plane, query) in self.planes.chunks_exact(words).enumerate() {
                            let shared: u32 = query
                                .iter()
                                .zip(row)
                                .map(|(query, row)| (query & row).count_ones())
                                .sum();
                            cross += shared << (weight + plane);
                        }
                    }
                    scale
                        * (self.step * (cross as f32 - offset * self.sum)
                            + self.low * (total as f32 - offset * dims as f32))
                }),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::{rngs::StdRng, Rng, SeedableRng};

    #[test]
    fn an_estimate_stays_near_the_exact_cosine_at_every_width() {
        for dims in [100, 256, 768, 1536, 2048] {
            let mut rng = StdRng::seed_from_u64(dims as u64);
            let mut noise = || -> Vec<f32> {
                (0..dims)
                    .map(|_| (0..12).map(|_| rng.gen_range(-0.5f32..0.5)).sum())
                    .collect()
            };
            let query = noise();
            let shape = CodeShape::new(dims);
            let (mut codes, mut scales, mut exact) = (Vec::new(), Vec::new(), Vec::new());
            for row in 0..50 {
                let pull = row as f32 / 25.0 - 1.0;
                let vector: Vec<f32> = noise()
                    .iter()
                    .zip(&query)
                    .map(|(noise, query)| noise * 0.5 + query * pull)
                    .collect();
                scales.push(shape.encode(&vector, &mut codes));
                exact.push(vector::cosine_similarity(&query, &vector));
            }
            let mut estimates = Vec::new();
            CodedQuery::new(shape, &query).estimates(&codes, &scales, &mut estimates);
            for (estimate, exact) in estimates.iter().zip(&exact) {
                assert!(
                    (estimate - exact).abs() < 0.08,
                    "{dims} dims: {estimate} for {exact}"
                );
            }
        }
    }

    #[test]
    fn a_zero_vector_scores_zero() {
        let shape = CodeShape::new(256);
        let mut codes = Vec::new();
        let scale = shape.encode(&[0.0; 256], &mut codes);
        let mut estimates = Vec::new();
        CodedQuery::new(shape, &[1.0; 256]).estimates(&codes, &[scale], &mut estimates);
        assert_eq!(estimates, [0.0]);
    }
}
