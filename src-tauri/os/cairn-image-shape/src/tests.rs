use super::*;
use image::Rgb;

const ROOMY: Limits = Limits {
    image_bytes: 32_000,
    result_bytes: 200_000,
    images: 6,
};

fn png_of(image: &RgbImage) -> Vec<u8> {
    let mut bytes = Cursor::new(Vec::new());
    image.write_to(&mut bytes, ImageFormat::Png).unwrap();
    bytes.into_inner()
}

fn random(state: &mut u32) -> u32 {
    *state ^= *state << 13;
    *state ^= *state >> 17;
    *state ^= *state << 5;
    *state
}

fn noise(width: u32, height: u32) -> RgbImage {
    let mut state = 7;
    RgbImage::from_fn(width, height, |_, _| {
        Rgb(random(&mut state).to_le_bytes()[..3].try_into().unwrap())
    })
}

fn screen(width: u32, height: u32) -> RgbImage {
    let mut state = 11;
    let mut image = RgbImage::from_pixel(width, height, Rgb([28, 28, 27]));
    for line in (10..height.saturating_sub(14)).step_by(24) {
        for x in (10..width.saturating_sub(10)).step_by(9) {
            for dy in 0..12 {
                for dx in 0..7 {
                    let shade = (random(&mut state) % 200) as u8;
                    if shade > 110 {
                        image.put_pixel(x + dx, line + dy, Rgb([shade, shade, shade - 3]));
                    }
                }
            }
        }
    }
    image
}

fn decoded(piece: &Piece) -> RgbImage {
    image::load_from_memory(&piece.image.bytes)
        .unwrap()
        .into_rgb8()
}

fn assert_within(shaped: &Shaped, limits: &Limits) {
    assert!(!shaped.pieces.is_empty() && shaped.pieces.len() <= limits.images);
    assert!(shaped.bytes() <= limits.result_bytes, "{}", shaped.bytes());
    for piece in &shaped.pieces {
        assert!(piece.image.bytes.len() <= limits.image_bytes);
        assert_eq!(decoded(piece).dimensions(), (piece.width, piece.height));
    }
}

#[test]
fn an_image_already_within_the_limits_keeps_its_bytes() {
    let bytes = png_of(&noise(20, 20));
    let shaped = shape(&bytes, &ROOMY).unwrap();
    assert_eq!(shaped.form, Form::Original);
    assert_eq!(shaped.pieces[0].image.bytes, bytes);
    assert_eq!(shaped.note(Some("cairn://p/x/1/images/1"), None), None);
}

#[test]
fn a_few_flat_colours_are_re_encoded_without_loss() {
    let mut image = RgbImage::from_pixel(1200, 800, Rgb([28, 28, 27]));
    for (x, y, pixel) in image.enumerate_pixels_mut() {
        if (x / 40 + y / 40) % 3 == 0 {
            *pixel = Rgb([200, (x / 40) as u8, 40]);
        }
    }
    let mut original = Vec::new();
    image
        .write_with_encoder(image::codecs::png::PngEncoder::new_with_quality(
            &mut original,
            image::codecs::png::CompressionType::Uncompressed,
            image::codecs::png::FilterType::NoFilter,
        ))
        .unwrap();
    let shaped = shape(&original, &ROOMY).unwrap();
    assert_eq!(shaped.form, Form::Whole);
    assert_eq!(decoded(&shaped.pieces[0]), image);
    assert_eq!(shaped.note(None, None), None);
}

#[test]
fn a_dense_screen_becomes_an_overview_and_tiles_that_cover_it() {
    let limits = Limits {
        image_bytes: 90_000,
        result_bytes: 900_000,
        images: 9,
    };
    let image = screen(1000, 700);
    let shaped = shape(&png_of(&image), &limits).unwrap();
    assert_eq!(shaped.form, Form::Tiles);
    assert_within(&shaped, &limits);
    let covered = |x: u32, y: u32| {
        shaped.pieces[1..].iter().any(|piece| {
            let r = piece.region;
            (r.x..r.x + r.width).contains(&x) && (r.y..r.y + r.height).contains(&y)
        })
    };
    for y in (0..700).step_by(7).chain([699]) {
        for x in (0..1000).step_by(7).chain([999]) {
            assert!(covered(x, y), "{x},{y} is in no tile");
        }
    }
    for piece in &shaped.pieces[1..] {
        assert_eq!(
            (piece.width, piece.height),
            (piece.region.width, piece.region.height)
        );
    }
    let note = shaped.note(Some("cairn://p/x/1/images/1"), None).unwrap();
    assert!(note.contains(&format!("shown as {} images", shaped.pieces.len())));
    assert!(note.contains(&format!("2: {}", shaped.pieces[1].region)));
}

#[test]
fn too_many_tiles_or_too_many_bytes_leave_an_overview_that_names_region_reads() {
    let bytes = png_of(&screen(1000, 700));
    for limits in [
        Limits { images: 1, ..ROOMY },
        Limits { images: 2, ..ROOMY },
        Limits {
            images: 100,
            result_bytes: 40_000,
            ..ROOMY
        },
    ] {
        let shaped = shape(&bytes, &limits).unwrap();
        assert_eq!(shaped.form, Form::Overview, "{limits:?}");
        assert_within(&shaped, &limits);
        let note = shaped.note(Some("cairn://p/x/1/images/1"), None).unwrap();
        assert!(note.contains("`cairn://p/x/1/images/1?region=x,y,width,height`"));
        let cut = Region::whole(1000, 700).offset(40, 50);
        let note = shaped
            .note(Some("cairn://p/x/1/images/1"), Some(cut))
            .unwrap();
        assert!(note.contains("read a smaller part"), "{note}");
    }
}

#[test]
fn tiles_of_a_region_are_named_in_the_stored_images_pixels() {
    let limits = Limits {
        image_bytes: 90_000,
        result_bytes: 900_000,
        images: 9,
    };
    let shaped = shape(&png_of(&screen(1000, 700)), &limits).unwrap();
    let cut = Region::whole(1000, 700).offset(300, 200);
    let note = shaped.note(None, Some(cut)).unwrap();
    let first = shaped.pieces[1].region;
    assert!(note.contains(&format!("2: {},{},", first.x + 300, first.y + 200)));
}

#[test]
fn tiles_shrink_when_full_size_ones_are_too_many_and_still_cover_the_image() {
    let limits = Limits {
        image_bytes: 30_000,
        result_bytes: 300_000,
        images: 8,
    };
    let shaped = shape(&png_of(&screen(1000, 700)), &limits).unwrap();
    assert_eq!(shaped.form, Form::Tiles);
    assert_within(&shaped, &limits);
    let tile = &shaped.pieces[1];
    assert!(tile.width < tile.region.width);
    for (x, y) in [
        (0, 0),
        (999, 0),
        (0, 699),
        (999, 699),
        (500, 350),
        (333, 501),
    ] {
        assert!(
            shaped.pieces[1..].iter().any(|piece| {
                let r = piece.region;
                (r.x..r.x + r.width).contains(&x) && (r.y..r.y + r.height).contains(&y)
            }),
            "{x},{y} is in no tile"
        );
        assert!(shaped.pieces.iter().all(|piece| {
            piece.region.x + piece.region.width <= 1000
                && piece.region.y + piece.region.height <= 700
        }));
    }
    let note = shaped.note(Some("cairn://p/x/1/images/1"), None).unwrap();
    assert!(
        note.contains("% size") && note.contains("?region="),
        "{note}"
    );
}

#[test]
fn a_photograph_is_sent_as_jpeg() {
    let mut state = 3;
    let photo = RgbImage::from_fn(600, 400, |x, y| {
        let grain = (random(&mut state) % 12) as u8;
        Rgb([(x / 3) as u8 + grain, (y / 2) as u8 + grain, 90 + grain])
    });
    let limits = Limits {
        image_bytes: 80_000,
        ..ROOMY
    };
    let shaped = shape(&png_of(&photo), &limits).unwrap();
    assert_eq!(shaped.form, Form::Whole);
    assert_eq!(shaped.pieces[0].image.media_type, "image/jpeg");
    assert!(shaped
        .note(None, None)
        .unwrap()
        .contains("Colours were reduced"));
}

#[test]
fn a_small_accent_survives_colour_reduction() {
    let mut image = screen(800, 600);
    for y in 300..308 {
        for x in 400..408 {
            image.put_pixel(x, y, Rgb([220, 40, 40]));
        }
    }
    let reduced = palette::Histogram::new(&image).reduce(&image, 32);
    let [red, green, blue] = reduced.palette[usize::from(reduced.indices[304 * 800 + 404])];
    assert!(red > 200 && green < 60 && blue < 60, "{red} {green} {blue}");
    let [r, g, b] = reduced.palette[usize::from(reduced.indices[0])];
    assert_eq!([r, g, b], [28, 28, 27]);
}

#[test]
fn transparency_is_shown_on_white() {
    let clear = image::RgbaImage::from_pixel(4, 4, image::Rgba([10, 20, 30, 0]));
    assert_eq!(
        opaque(DynamicImage::ImageRgba8(clear)).get_pixel(0, 0),
        &Rgb([255, 255, 255])
    );
}

#[test]
fn a_region_is_cut_without_loss_and_must_lie_inside_the_image() {
    let image = noise(60, 40);
    let bytes = png_of(&image);
    let region: Region = "10,5,20,30".parse().unwrap();
    let cut = image::load_from_memory(&crop(&bytes, region).unwrap())
        .unwrap()
        .into_rgb8();
    assert_eq!(cut.dimensions(), (20, 30));
    assert_eq!(cut.get_pixel(0, 0), image.get_pixel(10, 5));
    assert_eq!(cut.get_pixel(19, 29), image.get_pixel(29, 34));

    for outside in ["50,0,11,1", "0,40,1,1", "4294967295,0,2,1"] {
        let error = crop(&bytes, outside.parse().unwrap()).unwrap_err();
        assert!(error.to_string().contains("60×40"), "{error}");
    }
    for malformed in ["", "1,2,3", "1,2,3,4,5", "a,0,1,1", "0,0,0,5", "-1,0,2,2"] {
        assert!(malformed.parse::<Region>().is_err(), "{malformed}");
    }
}

#[test]
fn what_cannot_be_shown_says_why() {
    let limits = Limits {
        image_bytes: 10,
        ..ROOMY
    };
    assert_eq!(shape(b"<svg/>", &ROOMY), Err(Unshowable::Unsupported));
    let bytes = png_of(&noise(50, 50));
    assert!(matches!(
        shape(&bytes[..bytes.len() / 2], &limits),
        Err(Unshowable::Corrupt(_))
    ));
    assert_eq!(shape(&bytes, &limits), Err(Unshowable::NoFit));
    assert_eq!(
        shape(&bytes, &Limits { images: 0, ..ROOMY }),
        Err(Unshowable::NoRoom)
    );
    let note = not_shown_note(Unshowable::NoFit, Some("cairn://p/x/1/images/1"));
    assert!(note.contains("You have not seen this image") && note.contains("images/1"));
}

#[test]
fn images_in_one_result_share_its_room() {
    let bytes = png_of(&screen(1000, 700));
    let limits = Limits { images: 4, ..ROOMY };
    let first = shape(&bytes, &limits.share(3)).unwrap();
    let second = shape(&bytes, &limits.after(&first).share(2)).unwrap();
    assert_eq!((first.form, second.form), (Form::Overview, Form::Overview));

    let mut left = limits;
    let shown = (0..7)
        .filter(|index| match shape(&bytes, &left.share(7 - index)) {
            Ok(shaped) => {
                assert_eq!(shaped.pieces.len(), 1);
                left = left.after(&shaped);
                true
            }
            Err(reason) => {
                assert_eq!(reason, Unshowable::NoRoom);
                false
            }
        })
        .count();
    assert_eq!(shown, limits.images);

    let single = Limits {
        images: 1,
        result_bytes: ROOMY.image_bytes,
        ..ROOMY
    };
    assert_eq!(single.share(2), single);
    let first = shape(&bytes, &single.share(2)).unwrap();
    let rest = single.after(&first);
    let crowded = shape(&bytes, &rest).unwrap_err();
    assert!(crowded.to_string().contains("a call of its own"));
    let sliver = Limits { images: 1, ..rest };
    assert_eq!(shape(&bytes, &sliver), Err(Unshowable::NoRoom));
}

#[test]
fn a_small_file_with_huge_dimensions_is_refused_from_its_header() {
    let mut bytes = Vec::new();
    let mut encoder = png::Encoder::new(&mut bytes, 30_000, 30_000);
    encoder.set_color(png::ColorType::Grayscale);
    encoder.set_depth(png::BitDepth::One);
    let mut writer = encoder.write_header().unwrap();
    writer
        .write_image_data(&vec![0; 30_000 / 8 * 30_000])
        .unwrap();
    writer.finish().unwrap();
    assert_eq!(
        shape(&bytes, &ROOMY),
        Err(Unshowable::TooLarge {
            width: 30_000,
            height: 30_000
        })
    );
}
