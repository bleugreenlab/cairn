use std::io;

// WHY: the kernel fills what fits and says nothing about the rest, so a full buffer is not proof of
// a complete listing.
pub(crate) fn read_whole<T: Copy>(
    blank: T,
    mut read: impl FnMut(&mut [T]) -> io::Result<usize>,
) -> io::Result<Vec<T>> {
    let mut capacity = read(&mut [])?.saturating_add(64);
    for _ in 0..4 {
        let mut entries = vec![blank; capacity];
        let filled = read(&mut entries)?;
        if filled < capacity {
            entries.truncate(filled);
            return Ok(entries);
        }
        capacity = capacity.saturating_mul(2);
    }
    Err(io::Error::other("the listing kept filling its buffer"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_full_buffer_is_read_again_not_taken_as_complete() {
        let mut reads = 0;
        let entries = read_whole(0, |buffer| {
            reads += 1;
            if buffer.is_empty() {
                return Ok(16);
            }
            let copied = buffer.len().min(90);
            for (index, entry) in buffer[..copied].iter_mut().enumerate() {
                *entry = index + 1;
            }
            Ok(copied)
        })
        .unwrap();
        assert_eq!(reads, 3);
        assert_eq!(entries, (1..=90).collect::<Vec<_>>());
    }

    #[test]
    fn a_listing_that_keeps_growing_is_an_error() {
        assert!(read_whole(0, |buffer| Ok(buffer.len().max(1))).is_err());
    }
}
