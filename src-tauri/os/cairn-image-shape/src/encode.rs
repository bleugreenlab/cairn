use crate::palette::{self, Histogram, Indexed};
use image::codecs::jpeg::JpegEncoder;
use image::RgbImage;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Encoded {
    pub media_type: &'static str,
    pub bytes: Vec<u8>,
    pub lossless: bool,
}

enum Step {
    Colours(usize),
    Jpeg(u8),
}

const INTERFACE: [Step; 6] = [
    Step::Colours(256),
    Step::Jpeg(85),
    Step::Colours(128),
    Step::Colours(64),
    Step::Jpeg(70),
    Step::Colours(32),
];

// WHY: a palette bands a photograph's gradients even when its file is the smaller one.
const PHOTOGRAPH: [Step; 4] = [
    Step::Jpeg(85),
    Step::Jpeg(70),
    Step::Jpeg(50),
    Step::Colours(32),
];

// WHY: the ladder's last step is rarely smaller than a sixth of its first, so a first step past
// this multiple of the limit ends the search instead of encoding a large image five more times.
const HOPELESS: usize = 8;

pub fn encode_within(image: &RgbImage, max_bytes: usize) -> Result<Encoded, usize> {
    if let Some(exact) = palette::exact(image) {
        let bytes = indexed_png(&exact);
        if bytes.len() <= max_bytes {
            return Ok(Encoded {
                media_type: "image/png",
                bytes,
                lossless: true,
            });
        }
    }
    let histogram = Histogram::new(image);
    let mut smallest = usize::MAX;
    let ladder: &[Step] = if histogram.is_photographic() {
        &PHOTOGRAPH
    } else {
        &INTERFACE
    };
    for step in ladder {
        let (media_type, bytes) = match step {
            Step::Colours(colours) => {
                ("image/png", indexed_png(&histogram.reduce(image, *colours)))
            }
            Step::Jpeg(quality) => ("image/jpeg", jpeg(image, *quality)),
        };
        if bytes.len() <= max_bytes {
            return Ok(Encoded {
                media_type,
                bytes,
                lossless: false,
            });
        }
        smallest = smallest.min(bytes.len());
        if smallest / HOPELESS > max_bytes {
            break;
        }
    }
    Err(smallest)
}

fn jpeg(image: &RgbImage, quality: u8) -> Vec<u8> {
    let mut bytes = Vec::new();
    JpegEncoder::new_with_quality(&mut bytes, quality)
        .encode_image(image)
        .expect("an in-memory RGB image under 65,536 pixels a side encodes as JPEG");
    bytes
}

fn indexed_png(image: &Indexed) -> Vec<u8> {
    let (depth, per_byte) = match image.palette.len() {
        0..=2 => (png::BitDepth::One, 8),
        3..=4 => (png::BitDepth::Two, 4),
        5..=16 => (png::BitDepth::Four, 2),
        _ => (png::BitDepth::Eight, 1),
    };
    let mut bytes = Vec::new();
    let mut encoder = png::Encoder::new(&mut bytes, image.width, image.height);
    encoder.set_color(png::ColorType::Indexed);
    encoder.set_depth(depth);
    encoder.set_palette(image.palette.concat());
    encoder.set_compression(png::Compression::High);
    encoder.set_filter(png::Filter::NoFilter);
    let packed: Vec<u8> = if per_byte == 1 {
        image.indices.clone()
    } else {
        let bits = 8 / per_byte;
        image
            .indices
            .chunks(image.width as usize)
            .flat_map(|row| {
                row.chunks(per_byte).map(move |group| {
                    group.iter().enumerate().fold(0u8, |byte, (at, index)| {
                        byte | (index << (8 - bits * (at + 1)))
                    })
                })
            })
            .collect()
    };
    let mut writer = encoder
        .write_header()
        .expect("an indexed PNG header for a non-empty image is valid");
    writer
        .write_image_data(&packed)
        .expect("the packed rows match the PNG header");
    writer.finish().expect("writing to memory does not fail");
    bytes
}
