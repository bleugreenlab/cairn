mod encode;
mod palette;
#[cfg(test)]
mod tests;

use encode::encode_within;
pub use encode::Encoded;
use image::imageops::{self, FilterType};
use image::{DynamicImage, ImageDecoder, ImageFormat, ImageReader, RgbImage};
use std::borrow::Cow;
use std::io::Cursor;

pub const MAX_PIXELS: u64 = 40_000_000;

const MAX_SIDE: u32 = 32_768;
const MAX_DECODE_BYTES: u64 = 400 * 1024 * 1024;

// WHY: a cut can land in the middle of a line of text; each tile repeats enough of its neighbour
// that one of the two shows the line whole.
const TILE_OVERLAP: u32 = 24;

// WHY: half scale is the size a 2× screenshot was laid out at, where its text still reads.
const TILE_SCALES: [f64; 5] = [1.0, 0.75, 0.6, 0.5, 0.4];

// WHY: tiles barely larger than the overview cost context and show nothing new.
const WORTHWHILE: f64 = 1.5;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    pub image_bytes: usize,
    pub result_bytes: usize,
    pub images: usize,
}

impl Limits {
    fn admits(&self, bytes: usize) -> bool {
        self.images > 0 && bytes <= self.piece_bytes()
    }

    pub fn share(&self, among: usize) -> Self {
        // WHY: with more images than room, each of the first ones gets one block; none gets tiles
        // at the cost of another image not being shown.
        let shares = among.min(self.images).max(1);
        Self {
            result_bytes: self.result_bytes / shares,
            images: self.images / shares,
            ..*self
        }
    }

    pub fn after(&self, sent: &Shaped) -> Self {
        self.without(sent.bytes(), sent.pieces.len())
    }

    pub fn without(&self, bytes: usize, images: usize) -> Self {
        Self {
            result_bytes: self.result_bytes.saturating_sub(bytes),
            images: self.images.saturating_sub(images),
            ..*self
        }
    }

    fn piece_bytes(&self) -> usize {
        self.image_bytes.min(self.result_bytes)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Region {
    pub x: u32,
    pub y: u32,
    pub width: u32,
    pub height: u32,
}

impl std::fmt::Display for Region {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{},{},{},{}", self.x, self.y, self.width, self.height)
    }
}

impl std::str::FromStr for Region {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, String> {
        let refusal = || {
            format!(
                "region takes four whole numbers in the image's own pixels, `x,y,width,height`, \
                 with width and height above 0 (got `{text}`)"
            )
        };
        let numbers = text
            .split(',')
            .map(|part| part.trim().parse::<u32>().map_err(|_| refusal()))
            .collect::<Result<Vec<_>, _>>()?;
        match numbers[..] {
            [x, y, width, height] if width > 0 && height > 0 => Ok(Self {
                x,
                y,
                width,
                height,
            }),
            _ => Err(refusal()),
        }
    }
}

impl Region {
    fn whole(width: u32, height: u32) -> Self {
        Self {
            x: 0,
            y: 0,
            width,
            height,
        }
    }

    fn halves(self) -> [Self; 2] {
        let mut first = self;
        let mut second = self;
        if self.width >= self.height {
            first.width = self.width / 2;
            second.x += first.width;
            second.width -= first.width;
        } else {
            first.height = self.height / 2;
            second.y += first.height;
            second.height -= first.height;
        }
        [first, second]
    }

    fn widened(self, by: u32, width: u32, height: u32) -> Self {
        let x = self.x.saturating_sub(by);
        let y = self.y.saturating_sub(by);
        Self {
            x,
            y,
            width: (self.x + self.width + by).min(width) - x,
            height: (self.y + self.height + by).min(height) - y,
        }
    }

    fn at_full_size(self, scaled: (u32, u32), full: (u32, u32)) -> Self {
        let start = |at: u32, scaled: u32, full: u32| {
            (u64::from(at) * u64::from(full) / u64::from(scaled)) as u32
        };
        let end = |at: u32, scaled: u32, full: u32| {
            (u64::from(at) * u64::from(full)).div_ceil(u64::from(scaled)) as u32
        };
        let (x, y) = (
            start(self.x, scaled.0, full.0),
            start(self.y, scaled.1, full.1),
        );
        Self {
            x,
            y,
            width: end(self.x + self.width, scaled.0, full.0) - x,
            height: end(self.y + self.height, scaled.1, full.1) - y,
        }
    }

    pub fn offset(self, x: u32, y: u32) -> Self {
        Self {
            x: self.x + x,
            y: self.y + y,
            ..self
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Unshowable {
    #[error("it is not a PNG, JPEG, GIF or WebP image")]
    Unsupported,
    #[error("it could not be decoded: {0}")]
    Corrupt(String),
    #[error("at {width}×{height} it has more pixels than Cairn decodes")]
    TooLarge { width: u32, height: u32 },
    #[error("no version of it fits this client's image limit")]
    NoFit,
    #[error(
        "the images before it used this result's room for images; read it in a call of its own"
    )]
    NoRoom,
    #[error("region {region} is outside the image, which is {width}×{height}")]
    OutsideImage {
        region: Region,
        width: u32,
        height: u32,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Form {
    Original,
    Whole,
    Tiles,
    Overview,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Piece {
    pub region: Region,
    pub width: u32,
    pub height: u32,
    pub image: Encoded,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Shaped {
    pub width: u32,
    pub height: u32,
    pub form: Form,
    pub pieces: Vec<Piece>,
}

impl Shaped {
    pub fn bytes(&self) -> usize {
        self.pieces
            .iter()
            .map(|piece| piece.image.bytes.len())
            .sum()
    }

    // WHY: `cut` is where a region read's image sits in the stored one, so every region named here
    // is an address the reader can use as written.
    pub fn note(&self, address: Option<&str>, cut: Option<Region>) -> Option<String> {
        let (left, top) = cut.map_or((0, 0), |cut| (cut.x, cut.y));
        let size = format!("{}×{}", self.width, self.height);
        let reduced = self.pieces.iter().any(|piece| !piece.image.lossless);
        let colours = if reduced {
            " Colours were reduced to fit, so close shades may look alike."
        } else {
            ""
        };
        let detail = |lead: &str| {
            address.map_or(String::new(), |address| {
                format!(
                    " {lead} `{address}?region=x,y,width,height`, in the stored image's pixels."
                )
            })
        };
        match self.form {
            Form::Original => None,
            Form::Whole => reduced.then(|| {
                format!(
                    "[This {size} image is shown whole at full size.{colours}{}]",
                    detail("For exact colours in one part, read")
                )
            }),
            Form::Tiles => {
                let overview = &self.pieces[0];
                let tiles = self.pieces[1..]
                    .iter()
                    .enumerate()
                    .map(|(index, tile)| {
                        format!("{}: {}", index + 2, tile.region.offset(left, top))
                    })
                    .collect::<Vec<_>>()
                    .join("; ");
                let first = &self.pieces[1];
                let percent =
                    (100.0 * f64::from(first.width) / f64::from(first.region.width)).round();
                let (scale, closer) = if percent < 100.0 {
                    (
                        format!("at {percent}% size"),
                        detail("To see a part at full size, read"),
                    )
                } else {
                    ("at full size".to_string(), String::new())
                };
                Some(format!(
                    "[This {size} image is shown as {} images. Image 1 is all of it, shrunk to \
                     {}×{}. The others are parts of it {scale}, each named by its x,y,width,height \
                     in the stored image: {tiles}.{colours}{closer}]",
                    self.pieces.len(),
                    overview.width,
                    overview.height,
                ))
            }
            Form::Overview => {
                let shown = &self.pieces[0];
                let lead = if cut.is_some() {
                    "To see it at full size, read a smaller part with"
                } else {
                    "Read a part at full size with"
                };
                Some(format!(
                    "[This {size} image is shown shrunk to {}×{}, so small text and exact spacing \
                     may not be readable.{colours}{}]",
                    shown.width,
                    shown.height,
                    detail(lead)
                ))
            }
        }
    }
}

pub fn not_shown_note(reason: impl std::fmt::Display, address: Option<&str>) -> String {
    let stored = address.map_or(String::new(), |address| {
        format!(" It is stored at `{address}`.")
    });
    format!("[Image not shown: {reason}. You have not seen this image.{stored}]")
}

type ByteReader<'a> = ImageReader<Cursor<&'a [u8]>>;

fn reader(bytes: &[u8]) -> Result<(ImageFormat, ByteReader<'_>), Unshowable> {
    let mut reader = ImageReader::new(Cursor::new(bytes))
        .with_guessed_format()
        .map_err(|error| Unshowable::Corrupt(error.to_string()))?;
    let format = reader
        .format()
        .filter(|format| {
            matches!(
                format,
                ImageFormat::Png | ImageFormat::Jpeg | ImageFormat::Gif | ImageFormat::WebP
            )
        })
        .ok_or(Unshowable::Unsupported)?;
    let mut limits = image::Limits::default();
    limits.max_image_width = Some(MAX_SIDE);
    limits.max_image_height = Some(MAX_SIDE);
    limits.max_alloc = Some(MAX_DECODE_BYTES);
    reader.limits(limits);
    Ok((format, reader))
}

fn header(bytes: &[u8]) -> Result<(ImageFormat, u32, u32), Unshowable> {
    let (format, reader) = reader(bytes)?;
    let (width, height) = reader
        .into_dimensions()
        .map_err(|error| Unshowable::Corrupt(error.to_string()))?;
    Ok((format, width, height))
}

fn decode(bytes: &[u8]) -> Result<DynamicImage, Unshowable> {
    let corrupt = |error: image::ImageError| Unshowable::Corrupt(error.to_string());
    let (_, width, height) = header(bytes)?;
    if u64::from(width) * u64::from(height) > MAX_PIXELS || width.max(height) > MAX_SIDE {
        return Err(Unshowable::TooLarge { width, height });
    }
    let mut decoder = reader(bytes)?.1.into_decoder().map_err(corrupt)?;
    let orientation = decoder.orientation().map_err(corrupt)?;
    let mut image = DynamicImage::from_decoder(decoder).map_err(corrupt)?;
    image.apply_orientation(orientation);
    Ok(image)
}

fn opaque(image: DynamicImage) -> RgbImage {
    if !image.color().has_alpha() {
        return image.into_rgb8();
    }
    let image = image.into_rgba8();
    let mut flat = RgbImage::new(image.width(), image.height());
    for (from, to) in image.pixels().zip(flat.pixels_mut()) {
        let [red, green, blue, alpha] = from.0.map(u32::from);
        to.0 = [red, green, blue]
            .map(|channel| ((channel * alpha + 255 * (255 - alpha) + 127) / 255) as u8);
    }
    flat
}

pub fn crop(bytes: &[u8], region: Region) -> Result<Vec<u8>, Unshowable> {
    let image = decode(bytes)?;
    let (width, height) = (image.width(), image.height());
    let inside = |start: u32, length: u32, bound: u32| {
        length > 0 && start.checked_add(length).is_some_and(|end| end <= bound)
    };
    if !inside(region.x, region.width, width) || !inside(region.y, region.height, height) {
        return Err(Unshowable::OutsideImage {
            region,
            width,
            height,
        });
    }
    let mut cut = Cursor::new(Vec::new());
    image
        .crop_imm(region.x, region.y, region.width, region.height)
        .write_to(&mut cut, ImageFormat::Png)
        .map_err(|error| Unshowable::Corrupt(error.to_string()))?;
    Ok(cut.into_inner())
}

pub fn shape(bytes: &[u8], limits: &Limits) -> Result<Shaped, Unshowable> {
    let (format, width, height) = header(bytes)?;
    if limits.admits(bytes.len()) {
        return Ok(Shaped {
            width,
            height,
            form: Form::Original,
            pieces: vec![Piece {
                region: Region::whole(width, height),
                width,
                height,
                image: Encoded {
                    media_type: format.to_mime_type(),
                    bytes: bytes.to_vec(),
                    lossless: true,
                },
            }],
        });
    }
    // WHY: a sliver of room left by earlier images would yield a thumbnail too small to use.
    if limits.images == 0 || limits.result_bytes < limits.image_bytes / 2 {
        return Err(Unshowable::NoRoom);
    }
    let image = opaque(decode(bytes)?);
    let (width, height) = image.dimensions();
    let shaped = |form, pieces| Shaped {
        width,
        height,
        form,
        pieces,
    };
    if let Some(whole) = whole(&image, limits) {
        return Ok(shaped(Form::Whole, vec![whole]));
    }
    let overview = overview(&image, limits).ok_or(Unshowable::NoFit)?;
    let room = limits.result_bytes - overview.image.bytes.len();
    let shrunk = f64::from(overview.width) / f64::from(width);
    if limits.images > 2 {
        for scale in TILE_SCALES {
            if scale < shrunk * WORTHWHILE {
                break;
            }
            if let Some(tiles) = tiles(&image, scale, limits, limits.images - 1, room) {
                let pieces = std::iter::once(overview).chain(tiles).collect();
                return Ok(shaped(Form::Tiles, pieces));
            }
        }
    }
    Ok(shaped(Form::Overview, vec![overview]))
}

fn whole(image: &RgbImage, limits: &Limits) -> Option<Piece> {
    let (width, height) = image.dimensions();
    Some(Piece {
        region: Region::whole(width, height),
        width,
        height,
        image: encode_within(image, limits.piece_bytes()).ok()?,
    })
}

fn overview(image: &RgbImage, limits: &Limits) -> Option<Piece> {
    let (full_width, full_height) = image.dimensions();
    let mut scale = 0.9;
    loop {
        let side = |length: u32| ((f64::from(length) * scale) as u32).max(1);
        let (width, height) = (side(full_width), side(full_height));
        let shrunk = imageops::resize(image, width, height, FilterType::CatmullRom);
        match encode_within(&shrunk, limits.piece_bytes()) {
            Ok(image) => {
                return Some(Piece {
                    region: Region::whole(full_width, full_height),
                    width,
                    height,
                    image,
                })
            }
            Err(_) if width == 1 && height == 1 => return None,
            Err(smallest) => {
                let step = (limits.piece_bytes() as f64 / smallest as f64).sqrt();
                scale *= step.clamp(0.3, 0.93);
            }
        }
    }
}

fn tiles(
    image: &RgbImage,
    scale: f64,
    limits: &Limits,
    max: usize,
    mut room: usize,
) -> Option<Vec<Piece>> {
    let side = |length: u32| ((f64::from(length) * scale) as u32).max(1);
    let (width, height) = (side(image.width()), side(image.height()));
    let scaled = if scale < 1.0 {
        Cow::Owned(imageops::resize(
            image,
            width,
            height,
            FilterType::CatmullRom,
        ))
    } else {
        Cow::Borrowed(image)
    };
    let overlap = side(TILE_OVERLAP);
    let mut waiting = Region::whole(width, height).halves().to_vec();
    waiting.reverse();
    let mut done = Vec::new();
    while let Some(core) = waiting.pop() {
        if done.len() + waiting.len() + 1 > max || core.width == 0 || core.height == 0 {
            return None;
        }
        let part = core.widened(overlap, width, height);
        let pixels =
            imageops::crop_imm(scaled.as_ref(), part.x, part.y, part.width, part.height).to_image();
        match encode_within(&pixels, limits.image_bytes) {
            Ok(encoded) => {
                room = room.checked_sub(encoded.bytes.len())?;
                done.push(Piece {
                    region: part.at_full_size((width, height), image.dimensions()),
                    width: part.width,
                    height: part.height,
                    image: encoded,
                });
            }
            Err(_) => {
                let [first, second] = core.halves();
                waiting.push(second);
                waiting.push(first);
            }
        }
    }
    Some(done)
}
