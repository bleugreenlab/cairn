use base64::Engine;
use cairn_common::read::ImageBlock;
use cairn_image_shape::{not_shown_note, shape, Form, Limits, Region};
use std::collections::{BTreeMap, BTreeSet};
use tokio::sync::Semaphore;

// WHY: a note for each unseen image can outgrow the result it is meant to survive in, so past this
// many one summary names them all.
const SEPARATE_NOTES: usize = 4;
const SUMMARY_ADDRESS_BYTES: usize = 2_000;

// WHY: one image can decode to 160 MB and hold a core for about a second, and agents choose the
// images.
static WORKERS: Semaphore = Semaphore::const_new(2);

pub async fn off_thread<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<T, String> {
    let permit = WORKERS.acquire().await.map_err(|error| error.to_string())?;
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        work()
    })
    .await
    .map_err(|error| error.to_string())
}

pub struct Wanted {
    pub image: ImageBlock,
    pub cut: Option<Region>,
}

impl Wanted {
    // WHY: a cell names a part of an image by its address with `?region=`; the citation and the
    // notes need the stored image's own address.
    pub fn addressed(mut image: ImageBlock) -> Self {
        let cut = image.uri.as_deref().and_then(region_of);
        if let (Some(_), Some(uri)) = (cut, &mut image.uri) {
            uri.truncate(uri.find('?').unwrap_or(uri.len()));
        }
        Self { image, cut }
    }

    fn address(&self) -> Option<String> {
        let uri = self.image.uri.as_deref()?;
        Some(match self.cut {
            Some(cut) => region_address(uri, cut),
            None => uri.to_string(),
        })
    }
}

pub fn region_address(uri: &str, region: Region) -> String {
    format!("{uri}?region={region}")
}

pub fn region_of(target: &str) -> Option<Region> {
    cairn_common::query::split_target_query(target)
        .ok()?
        .params
        .iter()
        .rev()
        .find(|param| param.key == "region")?
        .value
        .parse()
        .ok()
}

pub struct Fitted {
    pub blocks: Vec<ImageBlock>,
    pub note: Option<String>,
}

impl Fitted {
    fn not_shown(reason: impl std::fmt::Display, address: Option<&str>) -> Self {
        Self {
            blocks: Vec::new(),
            note: Some(not_shown_note(reason, address)),
        }
    }
}

pub struct FittedImages {
    pub each: Vec<Fitted>,
    pub summary: Option<String>,
    pub sent_bytes: usize,
    pub sent_images: usize,
}

fn fit_all(limits: Limits, wanted: Vec<Wanted>) -> FittedImages {
    let engine = base64::engine::general_purpose::STANDARD;
    let count = wanted.len();
    let mut left = limits;
    let mut sent_bytes = 0;
    let mut sent_images = 0;
    let each = wanted
        .into_iter()
        .enumerate()
        .map(|(index, wanted)| {
            let address = wanted.address();
            let Wanted { image, cut } = wanted;
            let bytes = match engine.decode(&image.data) {
                Ok(bytes) => bytes,
                Err(error) => return Fitted::not_shown(error, address.as_deref()),
            };
            let shaped = match shape(&bytes, &left.share(count - index)) {
                Ok(shaped) => shaped,
                Err(reason) => return Fitted::not_shown(reason, address.as_deref()),
            };
            left = left.after(&shaped);
            sent_bytes += shaped.bytes();
            sent_images += shaped.pieces.len();
            let note = shaped.note(image.uri.as_deref(), cut);
            if shaped.form == Form::Original {
                return Fitted {
                    blocks: vec![image],
                    note,
                };
            }
            // WHY: the first block alone carries the stored address, so the original is cited once.
            let blocks = shaped
                .pieces
                .into_iter()
                .enumerate()
                .map(|(index, piece)| ImageBlock {
                    mime_type: piece.image.media_type.to_string(),
                    data: engine.encode(&piece.image.bytes),
                    uri: image.uri.clone().filter(|_| index == 0),
                    at: image.at,
                })
                .collect();
            Fitted { blocks, note }
        })
        .collect();
    FittedImages {
        each,
        summary: None,
        sent_bytes,
        sent_images,
    }
}

pub async fn fit(limits: Limits, wanted: Vec<Wanted>) -> FittedImages {
    let addresses: Vec<Option<String>> = wanted.iter().map(Wanted::address).collect();
    let mut fitted = match off_thread(move || fit_all(limits, wanted)).await {
        Ok(fitted) => fitted,
        Err(error) => {
            log::error!("fitting images to a client's limits failed: {error}");
            FittedImages {
                each: addresses
                    .iter()
                    .map(|address| Fitted::not_shown("preparing it failed", address.as_deref()))
                    .collect(),
                summary: None,
                sent_bytes: 0,
                sent_images: 0,
            }
        }
    };
    let total = fitted.each.len();
    let mut unseen = Vec::new();
    for (one, address) in fitted.each.iter().zip(&addresses) {
        if one.blocks.is_empty() {
            unseen.push(address.as_deref());
        }
    }
    if unseen.len() <= SEPARATE_NOTES {
        return fitted;
    }
    for one in fitted.each.iter_mut().filter(|one| one.blocks.is_empty()) {
        one.note = None;
    }
    fitted.summary = Some(unseen_summary(&unseen, total, limits.images));
    fitted
}

fn unseen_summary(unseen: &[Option<&str>], total: usize, at_once: usize) -> String {
    let mut numbered: BTreeMap<&str, BTreeSet<u32>> = BTreeMap::new();
    let mut others = BTreeSet::new();
    for address in unseen.iter().flatten() {
        match address
            .rsplit_once('/')
            .and_then(|(collection, number)| Some((collection, number.parse().ok()?)))
        {
            Some((collection, number)) => {
                numbered.entry(collection).or_default().insert(number);
            }
            None => {
                others.insert(*address);
            }
        }
    }
    let mut groups = Vec::new();
    let (mut room, mut unlisted) = (SUMMARY_ADDRESS_BYTES, 0);
    let mut fits = |entry: &str, count: usize| {
        let fits = entry.len() <= room;
        if fits {
            room -= entry.len();
        } else {
            unlisted += count;
        }
        fits
    };
    for (collection, numbers) in &numbered {
        let mut ranges: Vec<(u32, u32)> = Vec::new();
        for &number in numbers {
            match ranges.last_mut() {
                Some((_, last)) if *last + 1 == number => *last = number,
                _ => ranges.push((number, number)),
            }
        }
        let lead = format!("`{collection}/N` for N = ");
        if !fits(&lead, numbers.len()) {
            continue;
        }
        let listed: Vec<String> = ranges
            .into_iter()
            .filter_map(|(first, last)| {
                let range = if first == last {
                    first.to_string()
                } else {
                    format!("{first}-{last}")
                };
                fits(&format!("{range}, "), (last - first) as usize + 1).then_some(range)
            })
            .collect();
        if !listed.is_empty() {
            groups.push(format!("{lead}{}", listed.join(", ")));
        }
    }
    for address in others {
        if fits(address, 1) {
            groups.push(format!("`{address}`"));
        }
    }
    let mut summary = format!(
        "[{} of the {total} images in this result are not shown, because it has no room for them or \
         they could not be prepared. You have not seen them.",
        unseen.len()
    );
    if !groups.is_empty() {
        summary.push_str(&format!(
            " Read them at most {at_once} at a time: {}.",
            groups.join("; ")
        ));
    }
    if unlisted > 0 {
        summary.push_str(&format!(
            " {unlisted} more addresses do not fit here; repeat the call for fewer images at once \
             to see those."
        ));
    }
    let unstored = unseen.iter().filter(|address| address.is_none()).count();
    if unstored > 0 {
        summary.push_str(&format!(
            " {unstored} of them were not stored; repeat the call for fewer images at once to see \
             those."
        ));
    }
    summary.push(']');
    summary
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_summary_stays_bounded_and_counts_what_it_could_not_list() {
        let addresses: Vec<String> = (0..4_000)
            .map(|number| format!("cairn://p/x/1/images/{}", number * 2))
            .collect();
        let mut unseen: Vec<Option<&str>> =
            addresses.iter().map(|one| Some(one.as_str())).collect();
        unseen.push(None);
        let summary = unseen_summary(&unseen, 4_009, 8);
        assert!(
            summary.len() < SUMMARY_ADDRESS_BYTES + 600,
            "{}",
            summary.len()
        );
        let listed = summary
            .split_once("N = ")
            .and_then(|(_, rest)| rest.split_once('.'))
            .map(|(numbers, _)| numbers.split(", ").count())
            .unwrap();
        assert!(
            summary.contains(&format!("{} more addresses do not fit", 4_000 - listed)),
            "{summary}"
        );
        assert!(summary.contains("1 of them were not stored"), "{summary}");
    }
}
