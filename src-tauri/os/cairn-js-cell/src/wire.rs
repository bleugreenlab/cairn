use djs_embed::{Data, Error};

const MAX_DEPTH: usize = 5000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Extent {
    pub decoded_bytes: usize,
    pub root_elements: Option<usize>,
}

// WHY: the engine's decoder has no memory limit, and its tree can be far larger than the
// encoding: a null is one byte, and a repeated key is an index that decodes to a full copy.
// This reads the pinned engine's wire format (its docs/wire.md) and refuses any other.
pub(crate) fn measure(wire: &[u8]) -> Result<Extent, Error> {
    scan(wire).ok_or_else(|| Error::Data("an encoded value could not be measured".into()))
}

struct Scan<'a>(&'a [u8]);

impl<'a> Scan<'a> {
    fn take(&mut self, len: usize) -> Option<&'a [u8]> {
        let (taken, rest) = self.0.split_at_checked(len)?;
        self.0 = rest;
        Some(taken)
    }

    fn byte(&mut self) -> Option<u8> {
        self.take(1).map(|taken| taken[0])
    }

    fn varint(&mut self) -> Option<usize> {
        let mut value = 0u64;
        for index in 0..5 {
            let byte = self.byte()?;
            value |= u64::from(byte & 0x7f) << (7 * index);
            if byte & 0x80 == 0 {
                return u32::try_from(value).ok().map(|value| value as usize);
            }
        }
        None
    }

    fn text(&mut self, tag: u8) -> Option<usize> {
        match tag {
            0x10 | 0x12 => {
                if tag == 0x10 {
                    self.varint()?;
                }
                let len = self.varint()?;
                self.take(len).map(<[u8]>::len)
            }
            0x11 => {
                let units = self.varint()?;
                self.take(units.checked_mul(2)?)?;
                units.checked_mul(3)
            }
            _ => None,
        }
    }
}

fn scan(wire: &[u8]) -> Option<Extent> {
    const NODE: usize = size_of::<Data>();
    const KEY: usize = size_of::<(String, Data)>() - NODE;
    let mut input = Scan(wire);
    if input.take(4)? != b"DJW\x01" {
        return None;
    }
    let mut keys: Vec<usize> = Vec::new();
    let mut open: Vec<(bool, usize)> = Vec::new();
    let mut root_elements = None;
    let mut bytes = 0usize;
    loop {
        if let Some((true, _)) = open.last() {
            let len = match input.varint()? {
                0 => {
                    let tag = input.byte()?;
                    let len = input.text(tag)?;
                    keys.push(len);
                    bytes = bytes.saturating_add(len);
                    len
                }
                index => *keys.get(index - 1)?,
            };
            bytes = bytes.saturating_add(KEY).saturating_add(len);
        }
        bytes = bytes.saturating_add(NODE);
        match input.byte()? {
            0x00..=0x03 | 0x06 => {}
            0x04 => drop(input.take(4)?),
            0x05 => drop(input.take(8)?),
            0x07 => drop(input.take(1)?),
            tag @ 0x10..=0x12 => bytes = bytes.saturating_add(input.text(tag)?),
            0x30 => {
                let len = input.varint()?;
                input.take(len)?;
                bytes = bytes.saturating_add(len);
            }
            tag @ (0x20 | 0x21) => {
                let members = input.varint()?;
                if open.is_empty() && tag == 0x20 {
                    root_elements = Some(members);
                }
                if members > 0 {
                    if open.len() >= MAX_DEPTH {
                        return None;
                    }
                    open.push((tag == 0x21, members));
                    continue;
                }
            }
            _ => return None,
        }
        loop {
            let Some((_, left)) = open.last_mut() else {
                return input.0.is_empty().then_some(Extent {
                    decoded_bytes: bytes,
                    root_elements,
                });
            };
            *left -= 1;
            if *left > 0 {
                break;
            }
            open.pop();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn held(value: &Data) -> usize {
        size_of::<Data>()
            + match value {
                Data::String(text) => text.len(),
                Data::Bytes(bytes) => bytes.len(),
                Data::Array(items) => items.iter().map(held).sum(),
                Data::Object(entries) => entries
                    .iter()
                    .map(|(key, value)| size_of::<String>() + key.len() + held(value))
                    .sum(),
                _ => 0,
            }
    }

    #[test]
    fn the_measure_matches_the_decoded_tree_of_every_kind() {
        let entry = |n| {
            Data::object([
                ("name", Data::from("\u{fc}n\u{ef}")),
                ("n", Data::Number(n)),
            ])
        };
        let value = Data::Array(vec![
            Data::Undefined,
            Data::Null,
            Data::Bool(true),
            Data::Bool(false),
            Data::Number(7.0),
            Data::Number(70_000.0),
            Data::Number(0.5),
            Data::Hole,
            Data::Bytes(vec![1, 2, 3]),
            Data::Array(vec![]),
            Data::Object(vec![]),
            entry(1.0),
            entry(2.0),
        ]);
        let wire = value.to_wire();
        let extent = measure(&wire).unwrap();
        let key_table = "name".len() + "n".len();
        assert_eq!(
            extent.decoded_bytes,
            held(&Data::from_wire(&wire).unwrap()) + key_table
        );
        assert_eq!(extent.root_elements, Some(13));
        for cut in 0..wire.len() {
            assert!(measure(&wire[..cut]).is_err());
        }
        assert_eq!(
            measure(&Data::from("a").to_wire()).unwrap().root_elements,
            None
        );
    }
}
