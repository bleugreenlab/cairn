use image::RgbImage;
use std::collections::HashMap;

pub const MAX_COLOURS: usize = 256;

const BITS: u32 = 6;
const BUCKETS: usize = 1 << (3 * BITS);
const PHOTOGRAPHIC_SHADES: usize = 6_000;

pub struct Indexed {
    pub width: u32,
    pub height: u32,
    pub palette: Vec<[u8; 3]>,
    pub indices: Vec<u8>,
}

pub fn exact(image: &RgbImage) -> Option<Indexed> {
    let mut seen: HashMap<[u8; 3], u8> = HashMap::new();
    let mut palette = Vec::new();
    let mut indices = Vec::with_capacity(image.as_raw().len() / 3);
    let mut last: Option<([u8; 3], u8)> = None;
    for pixel in image.pixels() {
        let colour = pixel.0;
        let index = match last {
            Some((same, index)) if same == colour => index,
            _ => match seen.get(&colour) {
                Some(index) => *index,
                None => {
                    let index = u8::try_from(palette.len()).ok()?;
                    palette.push(colour);
                    seen.insert(colour, index);
                    index
                }
            },
        };
        last = Some((colour, index));
        indices.push(index);
    }
    Some(Indexed {
        width: image.width(),
        height: image.height(),
        palette,
        indices,
    })
}

#[derive(Clone, Copy, Default)]
struct Bucket {
    count: u64,
    sum: [u64; 3],
}

pub struct Histogram {
    buckets: Vec<Bucket>,
    used: Vec<usize>,
}

fn bucket_of(colour: [u8; 3]) -> usize {
    colour.iter().fold(0, |key, channel| {
        (key << BITS) | usize::from(channel >> (8 - BITS))
    })
}

fn channel_of(bucket: usize, channel: usize) -> usize {
    (bucket >> (BITS as usize * (2 - channel))) & ((1 << BITS) - 1)
}

struct ColourBox {
    members: Vec<usize>,
    count: u64,
    axis: usize,
    low: usize,
    high: usize,
}

impl ColourBox {
    fn new(members: Vec<usize>, buckets: &[Bucket]) -> Self {
        let mut widest = (0, 0, 0);
        for axis in 0..3 {
            let values = members.iter().map(|bucket| channel_of(*bucket, axis));
            let low = values.clone().min().unwrap_or(0);
            let high = values.max().unwrap_or(0);
            if high - low > widest.2 - widest.1 {
                widest = (axis, low, high);
            }
        }
        Self {
            count: members.iter().map(|bucket| buckets[*bucket].count).sum(),
            members,
            axis: widest.0,
            low: widest.1,
            high: widest.2,
        }
    }

    // WHY: weighted almost entirely by colour range, so a small accent such as a status dot keeps
    // its own entry instead of losing it to shades of a large background.
    fn priority(&self) -> f64 {
        (self.high - self.low) as f64 * (self.count as f64).powf(0.25)
    }
}

impl Histogram {
    pub fn new(image: &RgbImage) -> Self {
        let mut buckets = vec![Bucket::default(); BUCKETS];
        for pixel in image.pixels() {
            let bucket = &mut buckets[bucket_of(pixel.0)];
            bucket.count += 1;
            for (sum, channel) in bucket.sum.iter_mut().zip(pixel.0) {
                *sum += u64::from(channel);
            }
        }
        let used = (0..BUCKETS).filter(|key| buckets[*key].count > 0).collect();
        Self { buckets, used }
    }

    pub fn is_photographic(&self) -> bool {
        self.used.len() > PHOTOGRAPHIC_SHADES
    }

    pub fn reduce(&self, image: &RgbImage, colours: usize) -> Indexed {
        let colours = colours.clamp(1, MAX_COLOURS);
        let mut boxes = vec![ColourBox::new(self.used.clone(), &self.buckets)];
        while boxes.len() < colours {
            let Some(index) = (0..boxes.len())
                .filter(|index| boxes[*index].high > boxes[*index].low)
                .max_by(|a, b| boxes[*a].priority().total_cmp(&boxes[*b].priority()))
            else {
                break;
            };
            let ColourBox {
                members,
                axis,
                low,
                high,
                ..
            } = boxes.swap_remove(index);
            let middle = (low + high) / 2;
            let (below, above) = members
                .into_iter()
                .partition(|bucket| channel_of(*bucket, axis) <= middle);
            boxes.push(ColourBox::new(below, &self.buckets));
            boxes.push(ColourBox::new(above, &self.buckets));
        }

        let mut index_of = vec![0u8; BUCKETS];
        let mut palette = Vec::with_capacity(boxes.len());
        for (index, colour_box) in boxes.iter().enumerate() {
            for bucket in &colour_box.members {
                index_of[*bucket] = index as u8;
            }
            // WHY: the commonest shade rather than the mean, so flat interface surfaces keep their
            // colour.
            let commonest = colour_box
                .members
                .iter()
                .map(|bucket| self.buckets[*bucket])
                .max_by_key(|bucket| bucket.count)
                .unwrap_or_default();
            palette.push(
                commonest
                    .sum
                    .map(|sum| (sum / commonest.count.max(1)) as u8),
            );
        }
        Indexed {
            width: image.width(),
            height: image.height(),
            palette,
            indices: image
                .pixels()
                .map(|pixel| index_of[bucket_of(pixel.0)])
                .collect(),
        }
    }
}
