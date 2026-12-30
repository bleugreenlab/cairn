use std::io::Cursor;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use base64::Engine;
use cairn_common::delivery::{
    AGY_TOOL_RESULT_IMAGES as IMAGES, AGY_TOOL_RESULT_IMAGE_BYTES as IMAGE_BYTES,
};
use cairn_common::read::ImageBlock;
use cairn_image_shape::{crop, not_shown_note, shape, Limits, Region};
use cairn_models::session::agy::launch::AgyStart;

use crate::driver::{pinned_version, Contract, Outcome, Turn};
use crate::{halves_png, names_in_order, offloaded_since, pasted_turn, run, two_colours};
use crate::{INSTRUCTIONS, TURN};

const REPEATS: usize = 3;
const AT_ONCE: usize = 3;
const SESSION_CAP: usize = 80;
// WHY: nextest ends a test after ten minutes and the longest turn here is three, so no session
// opens later than this.
const TIME_CAP: Duration = Duration::from_secs(400);
const READING_TURN: Duration = Duration::from_secs(180);
const OTHER_MODEL: &str = "gemini-4-carbon";

const TOLERANCE: f64 = 0.15;
const MOST_REGION_READS: usize = 8;

// WHY: these sit just inside and just outside the cut-off mcp_image_cutoff_measurement found on
// agy 1.6.5 with gemini-4-neon, to test it on another model.
const UNDER_CUTOFF: usize = 9_600;
const OVER_CUTOFF: usize = 10_700;

const SCREEN: &[u8] = include_bytes!("screen/screen.png");
const QUESTIONS: &str = include_str!("screen/questions.json");

fn base64_of(bytes: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

struct Picture {
    bytes: Vec<u8>,
    media_type: &'static str,
    width: u32,
    height: u32,
    left: &'static str,
    right: &'static str,
}

fn picture(width: u32, height: u32, noise: u8) -> Result<Picture, String> {
    let ((left, left_rgb), (right, right_rgb)) = two_colours();
    Ok(Picture {
        bytes: halves_png(width, height, left_rgb, right_rgb, noise)?,
        media_type: "image/png",
        width,
        height,
        left,
        right,
    })
}

fn padded(mut picture: Picture, total: usize) -> Result<Picture, String> {
    const TRAILER: usize = 12;
    const CHUNK_FRAMING: usize = 12;
    let filler = total
        .checked_sub(picture.bytes.len() + CHUNK_FRAMING)
        .ok_or("the picture is already larger than its padded size")?;
    let mut body = b"prVt".to_vec();
    body.resize(4 + filler, b'x');
    let mut chunk = (filler as u32).to_be_bytes().to_vec();
    chunk.extend(&body);
    let mut crc = flate2::Crc::new();
    crc.update(&body);
    chunk.extend(crc.sum().to_be_bytes());
    let at = picture.bytes.len() - TRAILER;
    picture.bytes.splice(at..at, chunk);
    Ok(picture)
}

fn as_jpeg(picture: Picture) -> Result<Picture, String> {
    converted(picture, image::ImageFormat::Jpeg)
}

fn converted(mut picture: Picture, format: image::ImageFormat) -> Result<Picture, String> {
    let decoded = image::load_from_memory(&picture.bytes).map_err(|error| error.to_string())?;
    let mut bytes = Cursor::new(Vec::new());
    decoded
        .into_rgb8()
        .write_to(&mut bytes, format)
        .map_err(|error| error.to_string())?;
    picture.bytes = bytes.into_inner();
    picture.media_type = format.to_mime_type();
    Ok(picture)
}

fn sized(most: usize) -> Result<Picture, String> {
    sized_as(image::ImageFormat::Png, most)
}

fn sized_as(format: image::ImageFormat, most: usize) -> Result<Picture, String> {
    let mut pixels = most as f64 / 2.4;
    loop {
        let width = (pixels * 1.25).sqrt() as u32;
        let mut made = picture(width, (pixels / f64::from(width)) as u32, 31)?;
        if format != image::ImageFormat::Png {
            made = converted(made, format)?;
        }
        let size = made.bytes.len();
        if (most * 97 / 100..=most).contains(&size) {
            return Ok(made);
        }
        pixels *= most as f64 * 0.985 / size as f64;
    }
}

fn limits(images: usize) -> Limits {
    Limits {
        image_bytes: IMAGE_BYTES,
        result_bytes: IMAGE_BYTES * images,
        images,
    }
}

type Pictures = Box<dyn Fn() -> Result<Vec<Picture>, String> + Sync>;

struct Case {
    label: String,
    pictures: Pictures,
    text_bytes: usize,
    model: Option<&'static str>,
}

impl Case {
    fn one(
        label: impl Into<String>,
        make: impl Fn() -> Result<Picture, String> + Sync + 'static,
    ) -> Self {
        Self::many(label, move || Ok(vec![make()?]))
    }

    fn many(
        label: impl Into<String>,
        make: impl Fn() -> Result<Vec<Picture>, String> + Sync + 'static,
    ) -> Self {
        Self {
            label: label.into(),
            pictures: Box::new(make),
            text_bytes: 0,
            model: None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Verdict {
    Seen,
    Unseen,
    Mixed,
}

struct Sighting {
    size: String,
    seen: Result<Vec<bool>, String>,
    offloaded: bool,
    reply: String,
}

fn verdict(sightings: &[Sighting]) -> Verdict {
    let conclusive: Vec<&Vec<bool>> = sightings
        .iter()
        .filter_map(|sighting| sighting.seen.as_ref().ok())
        .collect();
    if conclusive.len() < 2 {
        return Verdict::Mixed;
    }
    // WHY: a majority, because one misnamed colour would otherwise end a run the operator approved
    // once. The table prints every session.
    let whole = conclusive
        .iter()
        .filter(|seen| seen.iter().all(|one| *one))
        .count();
    match (whole * 2).cmp(&conclusive.len()) {
        std::cmp::Ordering::Greater => Verdict::Seen,
        std::cmp::Ordering::Less => Verdict::Unseen,
        std::cmp::Ordering::Equal => Verdict::Mixed,
    }
}

fn shown(text: &str) -> String {
    text.replace(['\n', '|'], " ").chars().take(70).collect()
}

fn line_of(reply: &str, number: usize) -> Option<&str> {
    reply.lines().find_map(|line| {
        let (head, rest) = line.split_once(':')?;
        let digits: String = head.chars().filter(char::is_ascii_digit).collect();
        (digits.parse() == Ok(number)).then(|| rest.trim())
    })
}

type Sight<'a> = Box<dyn Fn(&Case, usize) -> Result<Sighting, String> + Sync + 'a>;

struct Lab<'a> {
    model: String,
    sight: Sight<'a>,
    opened: AtomicUsize,
    began: Instant,
}

impl<'a> Lab<'a> {
    fn new(
        model: &str,
        sight: impl Fn(&Case, usize) -> Result<Sighting, String> + Sync + 'a,
    ) -> Self {
        Self {
            model: model.to_string(),
            sight: Box::new(sight),
            opened: AtomicUsize::new(0),
            began: Instant::now(),
        }
    }

    fn claim(&self) -> Result<usize, String> {
        if self.began.elapsed() > TIME_CAP {
            return Err(format!("stopped after {} s", TIME_CAP.as_secs()));
        }
        let session = self.opened.fetch_add(1, Ordering::Relaxed);
        if session >= SESSION_CAP {
            return Err(format!("stopped at {SESSION_CAP} sessions"));
        }
        Ok(session)
    }

    fn each<T: Send>(
        &self,
        cases: usize,
        measure: impl Fn(usize, usize) -> T + Sync,
    ) -> (Vec<Vec<T>>, Outcome) {
        let next = AtomicUsize::new(0);
        let found: Mutex<Vec<(usize, T)>> = Mutex::new(Vec::new());
        let stopped: Mutex<Outcome> = Mutex::new(Ok(()));
        std::thread::scope(|scope| {
            for _ in 0..AT_ONCE {
                scope.spawn(|| loop {
                    let job = next.fetch_add(1, Ordering::Relaxed);
                    if job >= cases * REPEATS {
                        return;
                    }
                    match self.claim() {
                        Ok(session) => {
                            let result = measure(job / REPEATS, session);
                            found.lock().unwrap().push((job / REPEATS, result));
                        }
                        Err(reason) => {
                            *stopped.lock().unwrap() = Err(reason);
                            return;
                        }
                    }
                });
            }
        });
        let mut grouped: Vec<Vec<T>> = (0..cases).map(|_| Vec::new()).collect();
        for (case, result) in found.into_inner().unwrap() {
            grouped[case].push(result);
        }
        (grouped, stopped.into_inner().unwrap())
    }

    fn look(&self, title: &str, cases: &[Case]) -> Result<Vec<Verdict>, String> {
        let (grouped, stopped) = self.each(cases.len(), |case, session| {
            (self.sight)(&cases[case], session).unwrap_or_else(|error| Sighting {
                size: "?".to_string(),
                seen: Err(error),
                offloaded: false,
                reply: String::new(),
            })
        });
        let mut verdicts = Vec::new();
        let mut rows = String::new();
        for (case, sightings) in cases.iter().zip(&grouped) {
            let verdict = verdict(sightings);
            verdicts.push(verdict);
            let column = |cell: &dyn Fn(&Sighting) -> String| {
                sightings.iter().map(cell).collect::<Vec<_>>().join("; ")
            };
            rows.push_str(&format!(
                "| {} | {} | {verdict:?} | {} | {} | {} |\n",
                case.label,
                column(&|s| s.size.clone()),
                column(&|s| match &s.seen {
                    Ok(seen) =>
                        format!("{}/{}", seen.iter().filter(|one| **one).count(), seen.len()),
                    Err(error) => format!("inconclusive: {}", shown(error)),
                }),
                column(&|s| if s.offloaded { "yes" } else { "no" }.to_string()),
                column(&|s| shown(&s.reply)),
            ));
        }
        self.report(
            title,
            "| case | images sent | verdict | seen per session | offload line | replies |\n|---|---|---|---|---|---|",
            &rows,
        );
        stopped.map(|()| verdicts)
    }

    fn report(&self, title: &str, head: &str, rows: &str) {
        eprintln!(
            "\n## agy {} on {}: {title} ({} sessions so far, {} s)\n\n{head}\n{rows}",
            pinned_version(),
            self.model,
            self.opened.load(Ordering::Relaxed).min(SESSION_CAP),
            self.began.elapsed().as_secs(),
        );
    }
}

fn size_of(pictures: &[Picture]) -> String {
    pictures.first().map_or(String::new(), |p| {
        format!(
            "{}× {}×{} {} B",
            pictures.len(),
            p.width,
            p.height,
            p.bytes.len()
        )
    })
}

fn ask_agy(contract: &Contract, case: &Case, session: usize) -> Result<Sighting, String> {
    let pictures = (case.pictures)()?;
    let expected: Vec<(&str, &str)> = pictures
        .iter()
        .map(|picture| (picture.left, picture.right))
        .collect();
    let size = size_of(&pictures);
    let address = format!("cairn://p/contract/{}/images/1", session + 1);
    let filler = "This line is stub text of a fixed width.\n"
        .chars()
        .cycle()
        .take(case.text_bytes)
        .collect::<String>();
    let text = format!("=== {address} ===\n{filler}\n![image]({address})");
    let blocks: Vec<ImageBlock> = pictures
        .iter()
        .map(|picture| ImageBlock::inline(picture.media_type, base64_of(&picture.bytes)))
        .collect();
    contract
        .callback
        .serve_image(&address, Arc::new(move |_| (text.clone(), blocks.clone())));

    let mut residence = contract.residence(INSTRUCTIONS, true)?;
    if let Some(model) = case.model {
        residence.use_model(model);
    }
    let mut agy = contract.open(&residence, AgyStart::New)?;
    let before = agy.frames()?.len();
    let count = expected.len();
    let turn = agy.turn(
            &format!(
                "Call the cairn MCP read tool (`mcp_cairn_read`) exactly once with arguments {{\"paths\":[\"{address}\"]}}. It returns {count} image(s), each split into a left and a right half of one colour. Number the images 1 to {count} in the order they appear in the result, and reply with one line per image, for example `1: left: red, right: blue`. Use only the colours red, green, blue, yellow, black, white, orange and purple. For an image you cannot see, reply for example `1: NOT_VISIBLE`. Use no other tool."
            ),
            TURN,
        )?;
    let offloaded = offloaded_since(&agy.frames()?, before);
    agy.close();
    let reply = turn.response()?.to_string();
    let seen = only_reads(&turn, 1).map(|()| {
        expected
            .iter()
            .enumerate()
            .map(|(index, (left, right))| {
                line_of(&reply, index + 1).is_some_and(|line| names_in_order(line, left, right))
            })
            .collect()
    });
    Ok(Sighting {
        size,
        seen,
        offloaded,
        reply,
    })
}

fn only_reads(turn: &Turn, most: usize) -> Outcome {
    let reads = turn.calls_named("mcp__cairn__read");
    if reads.is_empty() || reads.len() > most || reads.len() != turn.tool_calls.len() {
        return Err(format!("calls were {:?}", turn.tool_names()));
    }
    match reads.iter().find(|read| read.is_error) {
        Some(failed) => Err(format!("a read failed: {:?}", failed.output)),
        None => Ok(()),
    }
}

const SMALL: usize = 7_500;
const LARGE: usize = 80_000;

fn bytes_or_dimensions(lab: &Lab) -> Result<Verdict, String> {
    let verdicts = lab.look(
        "bytes or dimensions",
        &[
            Case::one("noisy, 7.5 KB", || sized(SMALL)),
            Case::one("noisy, 80 KB", || sized(LARGE)),
            Case::one("1600×1000 flat", || picture(1600, 1000, 0)),
            Case::one("200×160 flat", || picture(200, 160, 0)),
            Case::one("64×48 flat, padded to 80 KB", || {
                padded(picture(64, 48, 0)?, LARGE)
            }),
            Case::one("64×48 noisy, JPEG", || as_jpeg(picture(64, 48, 31)?)),
        ],
    )?;
    match verdicts[..] {
        [Verdict::Seen, large, Verdict::Seen, ..] => Ok(large),
        _ => Err("bytes alone do not decide what is seen, so the search did not run".to_string()),
    }
}

fn step(lab: &Lab, size: usize) -> Result<Verdict, String> {
    Ok(lab.look(
        "searching for the cut-off",
        &[Case::one(format!("up to {size} B"), move || sized(size))],
    )?[0])
}

fn cutoff(lab: &Lab) -> Result<(usize, Option<usize>), String> {
    let (mut seen, mut unseen) = match bytes_or_dimensions(lab)? {
        Verdict::Seen => (LARGE, None),
        _ => (SMALL, Some(LARGE)),
    };
    while unseen.is_none() && seen < 1_000_000 {
        match step(lab, seen * 4)? {
            Verdict::Seen => seen *= 4,
            _ => unseen = Some(seen * 4),
        }
    }
    if let Some(above) = &mut unseen {
        while (*above - seen) as f64 > seen as f64 * TOLERANCE {
            let middle = (seen + *above) / 2;
            match step(lab, middle)? {
                Verdict::Seen => seen = middle,
                _ => *above = middle,
            }
        }
    }
    eprintln!("{seen} B seen; {unseen:?} not seen.");
    Ok((seen, unseen))
}

fn several(count: usize, size: usize) -> Case {
    Case::many(format!("{count} images, each up to {size} B"), move || {
        (0..count).map(|_| sized(size)).collect()
    })
}

fn declared_limits(lab: &Lab) -> Outcome {
    match lab.look(
        "the image limits Cairn declares",
        &[several(IMAGES, IMAGE_BYTES)],
    )?[..] {
        [Verdict::Seen] => Ok(()),
        ref other => Err(format!(
            "{IMAGES} images of up to {IMAGE_BYTES} B were not all seen ({other:?}). Run mcp_image_cutoff_measurement and mcp_images_per_result_measurement, then update AGY_TOOL_RESULT_IMAGE_BYTES, AGY_TOOL_RESULT_IMAGES and docs/backends.md"
        )),
    }
}

fn images_per_result(lab: &Lab) -> Result<Vec<Verdict>, String> {
    let on_other_model = |size: usize| Case {
        label: format!("1 image up to {size} B, {OTHER_MODEL}"),
        model: Some(OTHER_MODEL),
        ..several(1, size)
    };
    lab.look(
        "images per result, and the cut-off on another model",
        &[
            several(2, IMAGE_BYTES),
            several(4, IMAGE_BYTES),
            several(8, IMAGE_BYTES),
            several(12, IMAGE_BYTES),
            several(2, IMAGE_BYTES / 2),
            Case {
                label: format!("1 image up to {IMAGE_BYTES} B, beside 9 KB of text"),
                text_bytes: 9_000,
                ..several(1, IMAGE_BYTES)
            },
            Case::one(format!("1 WebP up to {UNDER_CUTOFF} B"), || {
                sized_as(image::ImageFormat::WebP, UNDER_CUTOFF)
            }),
            on_other_model(UNDER_CUTOFF),
            on_other_model(OVER_CUTOFF),
        ],
    )
}

#[derive(serde::Deserialize)]
struct Question {
    question: String,
    answer: String,
}

struct Reading {
    label: &'static str,
    limits: Option<Limits>,
    regions: bool,
}

struct Score {
    right: Vec<bool>,
    reads: usize,
    forms: String,
    seconds: u64,
    tokens: u64,
}

// WHY: the same crop, shape and note a production read makes, with one budget across the call.
fn shaped_read(
    address: &str,
    regions: &[Option<String>],
    limits: Limits,
) -> (String, Vec<ImageBlock>, String) {
    let mut left = limits;
    let (mut text, mut blocks, mut forms) = (String::new(), Vec::new(), Vec::new());
    for (index, region) in regions.iter().enumerate() {
        let share = left.share(regions.len() - index);
        let made = match region {
            None => shape(SCREEN, &share)
                .map(|shaped| (shaped, None))
                .map_err(|error| not_shown_note(error, Some(address))),
            Some(region) => region.parse::<Region>().and_then(|region| {
                crop(SCREEN, region)
                    .and_then(|cut| shape(&cut, &share))
                    .map(|shaped| (shaped, Some(region)))
                    .map_err(|error| not_shown_note(error, Some(address)))
            }),
        };
        let query = region
            .as_ref()
            .map_or(String::new(), |r| format!("?region={r}"));
        text.push_str(&format!("=== {address}{query} ===\n"));
        match made {
            Ok((shaped, region)) => {
                left = left.after(&shaped);
                forms.push(format!("{:?} of {}", shaped.form, shaped.pieces.len()));
                text.push_str(&format!("![image]({address})\n"));
                if let Some(note) = shaped.note(Some(address), region) {
                    text.push_str(&note);
                    text.push('\n');
                }
                blocks.extend(shaped.pieces.iter().map(|piece| {
                    ImageBlock::inline(piece.image.media_type, base64_of(&piece.image.bytes))
                        .placed_at(text.len())
                }));
            }
            Err(error) => {
                forms.push("NotShown".to_string());
                text.push_str(&error);
                text.push('\n');
            }
        }
    }
    (text, blocks, forms.join("+"))
}

fn input_tokens(frames: &[serde_json::Value]) -> u64 {
    let usage = frames
        .iter()
        .rev()
        .map(|frame| &frame["result"]["usage"])
        .find(|usage| usage.is_object());
    usage.map_or(0, |usage| {
        ["inputTokens", "cachedReadTokens"]
            .iter()
            .filter_map(|key| usage[*key].as_u64())
            .sum()
    })
}

fn read_screen(
    contract: &Contract,
    reading: &Reading,
    questions: &[Question],
    session: usize,
) -> Result<Score, String> {
    let asked = questions
        .iter()
        .enumerate()
        .map(|(index, question)| format!("{}. {}", index + 1, question.question))
        .collect::<Vec<_>>()
        .join("\n");
    let ask = format!(
        "Answer each question about that screenshot on its own line as `<number>: <answer>`, with nothing else. If you cannot read an answer, write `<number>: UNREADABLE`; do not guess.\n{asked}"
    );
    let began = Instant::now();
    let address = format!("cairn://p/contract/{}/images/1", session + 1);
    let forms = Arc::new(Mutex::new(Vec::<String>::new()));
    let (turn, reads, tokens) = match reading.limits {
        None => {
            let residence = contract.residence(INSTRUCTIONS, false)?;
            let mut agy = contract.open(&residence, AgyStart::New)?;
            let pasted = pasted_turn(
                &mut agy,
                &address,
                SCREEN.to_vec(),
                &format!("The attached image is a screenshot. Use no tools. {ask}"),
            )?;
            let tokens = input_tokens(&agy.frames()?);
            agy.close();
            if !pasted.turn.tool_calls.is_empty() {
                return Err(format!("calls were {:?}", pasted.turn.tool_names()));
            }
            (pasted.turn, 0, tokens)
        }
        Some(limits) => {
            let (served, recorded) = (address.clone(), Arc::clone(&forms));
            contract.callback.serve_image(
                &address,
                Arc::new(move |regions| {
                    let (text, blocks, form) = shaped_read(&served, regions, limits);
                    recorded.lock().unwrap().push(form);
                    (text, blocks)
                }),
            );
            let most = if reading.regions {
                1 + MOST_REGION_READS
            } else {
                1
            };
            let how = if reading.regions {
                format!("Then read the parts you need at full size, as the result explains, in at most {MOST_REGION_READS} more calls of the same tool.")
            } else {
                "Call it only once, even if the result offers more detail.".to_string()
            };
            let residence = contract.residence(INSTRUCTIONS, true)?;
            let mut agy = contract.open(&residence, AgyStart::New)?;
            let turn = agy.turn(
                &format!(
                    "Call the cairn MCP read tool (`mcp_cairn_read`) with arguments {{\"paths\":[\"{address}\"]}} to see a screenshot. {how} Use no other tool. {ask}"
                ),
                READING_TURN,
            )?;
            let tokens = input_tokens(&agy.frames()?);
            agy.close();
            only_reads(&turn, most)?;
            let reads = turn.tool_calls.len();
            (turn, reads, tokens)
        }
    };
    let reply = turn.response()?;
    let plain = |text: &str| {
        text.chars()
            .filter(char::is_ascii_alphanumeric)
            .collect::<String>()
            .to_uppercase()
    };
    let forms = forms.lock().unwrap().join(", ");
    Ok(Score {
        right: questions
            .iter()
            .enumerate()
            .map(|(index, question)| {
                line_of(reply, index + 1).is_some_and(|line| plain(line) == question.answer)
            })
            .collect(),
        reads,
        forms,
        seconds: began.elapsed().as_secs(),
        tokens,
    })
}

fn screen_readings(contract: &Contract, lab: &Lab) -> Outcome {
    let questions: Vec<Question> =
        serde_json::from_str(QUESTIONS).map_err(|error| error.to_string())?;
    let codes = questions
        .iter()
        .filter(|question| question.question.contains("code"))
        .count();
    let reading = |label, limits, regions| Reading {
        label,
        limits,
        regions,
    };
    let readings = [
        reading("original pasted into the prompt (ceiling)", None, false),
        reading("one image, then region reads", Some(limits(1)), true),
        reading("overview and tiles, 8 images", Some(limits(8)), false),
        reading("overview and tiles, 12 images", Some(limits(12)), false),
    ];
    let (grouped, stopped) = lab.each(readings.len(), |case, session| {
        read_screen(contract, &readings[case], &questions, session)
    });
    let mut rows = String::new();
    for (reading, scores) in readings.iter().zip(&grouped) {
        let column = |cell: &dyn Fn(&Score) -> String| {
            scores
                .iter()
                .map(|score| match score {
                    Ok(score) => cell(score),
                    Err(error) => format!("inconclusive: {}", shown(error)),
                })
                .collect::<Vec<_>>()
                .join("; ")
        };
        let right = |answers: &[bool]| {
            format!(
                "{}/{}",
                answers.iter().filter(|one| **one).count(),
                answers.len()
            )
        };
        rows.push_str(&format!(
            "| {} | {} | {} | {} | {} | {} | {} |\n",
            reading.label,
            column(&|score| right(&score.right[..codes])),
            column(&|score| right(&score.right[codes..])),
            column(&|score| score.reads.to_string()),
            column(&|score| score.forms.clone()),
            column(&|score| score.seconds.to_string()),
            column(&|score| score.tokens.to_string()),
        ));
    }
    lab.report(
        "reading a 2880×1800 screen",
        "| shape | small codes read | gaps judged | reads | forms | seconds | input tokens |\n|---|---|---|---|---|---|---|",
        &rows,
    );
    stopped
}

#[test]
fn images_at_the_declared_limits_reach_the_model() {
    run(|contract| {
        declared_limits(&Lab::new(&contract.model, |case, session| {
            ask_agy(contract, case, session)
        }))
    });
}

#[test]
#[ignore = "a measurement that spends about 45 agy sessions; run it with --run-ignored only"]
fn mcp_image_cutoff_measurement() {
    run(|contract| {
        cutoff(&Lab::new(&contract.model, |case, session| {
            ask_agy(contract, case, session)
        }))
        .map(drop)
    });
}

#[test]
#[ignore = "a measurement that spends 27 agy sessions; run it with --run-ignored only"]
fn mcp_images_per_result_measurement() {
    run(|contract| {
        images_per_result(&Lab::new(&contract.model, |case, session| {
            ask_agy(contract, case, session)
        }))
        .map(drop)
    });
}

#[test]
#[ignore = "a measurement that spends 12 agy sessions; run it with --run-ignored only"]
fn mcp_screen_reading_measurement() {
    run(|contract| {
        let lab = Lab::new(&contract.model, |case, session| {
            ask_agy(contract, case, session)
        });
        screen_readings(contract, &lab)
    });
}

fn simulated(visible: impl Fn(&[Picture], usize) -> bool + Sync + 'static) -> Lab<'static> {
    Lab::new("a simulated model", move |case, session| {
        let pictures = (case.pictures)()?;
        Ok(Sighting {
            size: size_of(&pictures),
            seen: Ok(vec![visible(&pictures, session); pictures.len()]),
            offloaded: true,
            reply: String::new(),
        })
    })
}

fn largest(pictures: &[Picture]) -> usize {
    pictures.iter().map(|p| p.bytes.len()).max().unwrap_or(0)
}

#[test]
fn measurement_finds_a_simulated_limit_within_its_sessions() {
    for limit in [9_000, 20_000, 48_000, 78_000, 200_000, 900_000] {
        let lab = simulated(move |pictures, _| largest(pictures) <= limit);
        let (seen, _) = cutoff(&lab).unwrap();
        assert!(
            seen * 100 >= limit * 84 && seen * 100 <= limit * 104,
            "{limit}: found {seen}"
        );
        assert!(lab.opened.load(Ordering::Relaxed) <= SESSION_CAP, "{limit}");
    }
    let lab = simulated(|pictures, _| pictures.iter().all(|p| p.width * p.height <= 9_000));
    assert!(cutoff(&lab).is_err(), "dimensions decide here");
}

#[test]
fn measurement_tells_a_limit_per_image_from_one_per_result() {
    use Verdict::{Seen, Unseen};
    let lab = simulated(|pictures, _| largest(pictures) <= 10_240);
    assert_eq!(
        images_per_result(&lab).unwrap(),
        [Seen, Seen, Seen, Seen, Seen, Seen, Seen, Seen, Unseen]
    );
    assert!(declared_limits(&lab).is_ok());
    let lab =
        simulated(|pictures, _| pictures.iter().map(|p| p.bytes.len()).sum::<usize>() <= 10_240);
    assert_eq!(
        images_per_result(&lab).unwrap(),
        [Unseen, Unseen, Unseen, Unseen, Seen, Seen, Seen, Seen, Unseen]
    );
    assert!(declared_limits(&lab).is_err());
}

#[test]
fn one_wrong_answer_does_not_end_the_measurement_and_a_blind_model_does() {
    let lab =
        simulated(|pictures, session| largest(pictures) <= 48_000 && session != 2 && session != 30);
    assert!(cutoff(&lab).is_ok());
    let lab = simulated(|_, _| false);
    assert!(cutoff(&lab).is_err());
    assert_eq!(lab.opened.load(Ordering::Relaxed), 6 * REPEATS);
}

#[test]
fn measurement_stops_at_its_session_cap_with_its_table_printed() {
    let lab = Lab::new("a simulated model", |_, _| Err("unused".to_string()));
    lab.opened.store(SESSION_CAP - 1, Ordering::Relaxed);
    let stopped = lab.look("cap", &[Case::one("any", || picture(8, 4, 0))]);
    assert_eq!(
        stopped.unwrap_err(),
        format!("stopped at {SESSION_CAP} sessions")
    );
}

#[test]
#[ignore = "requires CAIRN_AGY_CONTRACT_CAIRN_BIN pointing to a built cairn-cmd"]
fn a_served_image_crosses_cairns_mcp_server_in_order() {
    use std::io::{BufRead, BufReader, Write};
    use std::process::{Command, Stdio};

    let callback = crate::gateway::CallbackStub::start().unwrap();
    let address = "cairn://p/contract/1/images/1";
    let limits = limits(12);
    let whole = shape(SCREEN, &limits).unwrap().pieces.len();
    assert!(whole > 2, "the screen is served as tiles");
    let region = "1600,100,600,800";
    let cut = crop(SCREEN, region.parse().unwrap()).unwrap();
    let part = shape(&cut, &limits).unwrap().pieces.len();
    callback.serve_image(
        address,
        Arc::new(move |regions| {
            let (text, blocks, _) = shaped_read(address, regions, limits);
            (text, blocks)
        }),
    );
    let residence = tempfile::tempdir().unwrap();
    let mut child = Command::new(std::env::var_os("CAIRN_AGY_CONTRACT_CAIRN_BIN").unwrap())
        .arg("mcp")
        .env_clear()
        .env("HOME", residence.path())
        .env("CAIRN_HOME", residence.path())
        .env("CAIRN_RUN_ID", crate::gateway::RUN_ID)
        .envs(callback.server_env(residence.path()))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let mut ask = |message: serde_json::Value| writeln!(input, "{message}").unwrap();
    ask(
        serde_json::json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {
            "protocolVersion": "2025-06-18", "capabilities": {},
            "clientInfo": {"name": "agy-contract", "version": "1"}}}),
    );
    lines.next().unwrap().unwrap();
    ask(serde_json::json!({"jsonrpc": "2.0", "method": "notifications/initialized"}));
    for (id, paths, images) in [
        (2, vec![address.to_string()], whole),
        (3, vec![format!("{address}?region={region}")], part),
    ] {
        ask(
            serde_json::json!({"jsonrpc": "2.0", "id": id, "method": "tools/call",
            "params": {"name": "read", "arguments": {"paths": paths}}}),
        );
        let reply = lines
            .by_ref()
            .map(|line| serde_json::from_str::<serde_json::Value>(&line.unwrap()).unwrap())
            .find(|reply| reply["id"] == id)
            .unwrap();
        let blocks = reply["result"]["content"].as_array().unwrap();
        let found: Vec<&str> = blocks.iter().filter_map(|b| b["type"].as_str()).collect();
        assert_eq!(
            found,
            [vec!["text"], vec!["image"; images]].concat(),
            "{}",
            blocks[0]
        );
    }
    let _ = child.kill();
    let _ = child.wait();
}

#[test]
fn measurement_pictures_have_the_sizes_they_claim() {
    for most in [SMALL, LARGE, 320_000] {
        let made = sized(most).unwrap();
        assert!(made.bytes.len() <= most && made.bytes.len() * 100 >= most * 97);
    }
    let webp = sized_as(image::ImageFormat::WebP, UNDER_CUTOFF).unwrap();
    assert_eq!(
        image::guess_format(&webp.bytes).unwrap().to_mime_type(),
        webp.media_type
    );
    assert!((UNDER_CUTOFF * 97 / 100..=UNDER_CUTOFF).contains(&webp.bytes.len()));
    assert!(picture(1600, 1000, 0).unwrap().bytes.len() < SMALL);
    let padded = padded(picture(64, 48, 0).unwrap(), LARGE).unwrap();
    assert_eq!(padded.bytes.len(), LARGE);
    let decoded = image::load_from_memory(&padded.bytes).unwrap();
    assert_eq!((decoded.width(), decoded.height()), (64, 48));
    assert!(as_jpeg(picture(64, 48, 31).unwrap()).unwrap().bytes.len() < SMALL);
}

#[test]
fn measurement_replies_are_scored_by_their_own_line() {
    let reply = "1: left: red, right: blue\n**2**: NOT_VISIBLE\n10: ENKVHU";
    assert!(names_in_order(line_of(reply, 1).unwrap(), "red", "blue"));
    assert_eq!(line_of(reply, 2), Some("NOT_VISIBLE"));
    assert_eq!(line_of(reply, 10), Some("ENKVHU"));
    assert_eq!(line_of(reply, 3), None);
}

#[test]
fn the_measured_screen_is_served_within_its_limits() {
    let address = "cairn://p/contract/1/images/1";
    for images in [1, 8, 16] {
        let limits = limits(images);
        let regions = [
            None,
            Some("1600,100,600,400".to_string()),
            Some("9,9".to_string()),
        ];
        let (text, blocks, forms) = shaped_read(address, &regions, limits);
        eprintln!("{images} images: {forms}\n{text}");
        assert!(!blocks.is_empty() && blocks.len() <= images);
        let bytes: usize = blocks.iter().map(|block| block.data.len() / 4 * 3).sum();
        assert!(bytes <= limits.result_bytes);
        assert!(text.contains("region takes four whole numbers"));
    }
}
