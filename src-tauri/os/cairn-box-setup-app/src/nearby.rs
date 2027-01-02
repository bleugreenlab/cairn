use std::collections::{HashMap, HashSet};
use std::net::IpAddr;
use std::time::{Duration, Instant};

use cairn_box_setup::announce::{Announcement, Mode};
use cairn_box_setup::box_label;
use serde::Serialize;

const SHOWN: usize = 5;
const REMEMBERED: usize = 256;
const ADDRESSES: usize = 8;
const NOTICE_EVERY: Duration = Duration::from_secs(600);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Source {
    Mac,
    Orchestrator,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Hint {
    pub source: Source,
    pub name: String,
    pub announcement: Announcement,
    pub addresses: Vec<IpAddr>,
}

struct Seen {
    order: u64,
    announcement: Announcement,
    by: HashMap<(Source, String), Vec<IpAddr>>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Row {
    pub id: String,
    pub label: String,
    pub mode: Mode,
    pub model: String,
    pub cores: u32,
    pub memory_gib: u32,
    pub from_your_stick: Option<String>,
    pub addresses: Vec<IpAddr>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct List {
    pub boxes: Vec<Row>,
    pub more: usize,
}

#[derive(Default)]
pub struct Nearby {
    seen: HashMap<[u8; 16], Seen>,
    your_sticks: HashSet<String>,
    next: u64,
    noticed: Option<Instant>,
}

impl Nearby {
    pub fn made_stick(&mut self, stick_id: String) {
        self.your_sticks.insert(stick_id);
    }

    // WHY: it returns true at most once in ten minutes, however many boxes are announced, so a flood cannot become a stream of notices.
    pub fn heard(&mut self, hint: Hint, now: Instant) -> bool {
        let boot_id = hint.announcement.boot_id;
        let yours = self.is_yours(&hint.announcement);
        let is_new = !self.seen.contains_key(&boot_id);
        if is_new && self.seen.len() >= REMEMBERED {
            // WHY: a flood must not keep out the box made from the operator's own stick, so the newest stranger gives way.
            let stranger = self
                .seen
                .iter()
                .filter(|(_, seen)| yours && !self.is_yours(&seen.announcement))
                .max_by_key(|(_, seen)| seen.order)
                .map(|(boot_id, _)| *boot_id);
            let Some(stranger) = stranger else {
                return false;
            };
            self.seen.remove(&stranger);
        }
        let order = self.next;
        self.next += 1;
        let seen = self.seen.entry(boot_id).or_insert_with(|| Seen {
            order,
            announcement: hint.announcement,
            by: HashMap::new(),
        });
        let mut addresses = hint.addresses;
        addresses.truncate(ADDRESSES);
        let key = (hint.source, hint.name);
        if seen.by.len() < ADDRESSES || seen.by.contains_key(&key) {
            seen.by.insert(key, addresses);
        }
        let due = self
            .noticed
            .is_none_or(|noticed| now.saturating_duration_since(noticed) >= NOTICE_EVERY);
        if is_new && due {
            self.noticed = Some(now);
            return true;
        }
        false
    }

    pub fn gone(&mut self, source: Source, name: &str) {
        self.seen.retain(|_, seen| {
            seen.by
                .retain(|(by, named), _| *by != source || named != name);
            !seen.by.is_empty()
        });
    }

    fn is_yours(&self, announcement: &Announcement) -> bool {
        announcement
            .stick_id
            .as_ref()
            .is_some_and(|stick_id| self.your_sticks.contains(stick_id))
    }

    pub fn list(&self) -> List {
        let mut seen: Vec<_> = self.seen.values().collect();
        seen.sort_by_key(|seen| (!self.is_yours(&seen.announcement), seen.order));
        let boxes: Vec<_> = seen
            .iter()
            .take(SHOWN)
            .map(|seen| {
                let announcement = &seen.announcement;
                let mut addresses: Vec<_> = seen.by.values().flatten().copied().collect();
                addresses.sort_by_key(|address| (address.is_ipv6(), *address));
                addresses.dedup();
                addresses.truncate(ADDRESSES);
                Row {
                    id: announcement
                        .boot_id
                        .iter()
                        .map(|byte| format!("{byte:02x}"))
                        .collect(),
                    label: box_label(&announcement.boot_id).join("-"),
                    mode: announcement.mode,
                    model: announcement.model.clone(),
                    cores: announcement.cores,
                    memory_gib: announcement.memory_gib,
                    from_your_stick: announcement
                        .stick_id
                        .clone()
                        .filter(|_| self.is_yours(announcement)),
                    addresses,
                }
            })
            .collect();
        List {
            more: self.seen.len() - boxes.len(),
            boxes,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hint(source: Source, boot: u16, stick: Option<&str>) -> Hint {
        let mut boot_id = [0; 16];
        boot_id[..2].copy_from_slice(&boot.to_be_bytes());
        Hint {
            source,
            name: format!("box-{boot}"),
            announcement: Announcement {
                boot_id,
                mode: Mode::Install,
                stick_id: stick.map(str::to_owned),
                model: "Model".into(),
                cores: 8,
                memory_gib: 32,
            },
            addresses: vec![IpAddr::from([10, 0, (boot >> 8) as u8, boot as u8])],
        }
    }

    #[test]
    fn a_hundred_fakes_give_one_notice_and_five_rows() {
        let start = Instant::now();
        let mut nearby = Nearby::default();
        let notices = (0..100)
            .filter(|boot| {
                nearby.heard(
                    hint(Source::Mac, *boot, None),
                    start + Duration::from_secs(u64::from(*boot)),
                )
            })
            .count();
        assert_eq!(notices, 1);
        let list = nearby.list();
        assert_eq!((list.boxes.len(), list.more), (5, 95));
        assert!(!nearby.heard(
            hint(Source::Mac, 100, None),
            start + NOTICE_EVERY - Duration::from_secs(1)
        ));
        assert!(nearby.heard(hint(Source::Mac, 101, None), start + NOTICE_EVERY));
        assert!(!nearby.heard(hint(Source::Mac, 101, None), start + NOTICE_EVERY * 3));
    }

    #[test]
    fn a_flood_neither_grows_without_end_nor_hides_the_box_from_your_stick() {
        let now = Instant::now();
        let mut nearby = Nearby::default();
        nearby.made_stick("stk_mine".into());
        for boot in 0..2000 {
            nearby.heard(hint(Source::Mac, boot, Some("stk_other")), now);
        }
        assert_eq!(nearby.seen.len(), REMEMBERED);
        nearby.heard(hint(Source::Mac, 5000, Some("stk_mine")), now);
        assert_eq!(nearby.seen.len(), REMEMBERED);
        let list = nearby.list();
        assert_eq!(list.boxes[0].from_your_stick.as_deref(), Some("stk_mine"));
        assert!(list.boxes[1..]
            .iter()
            .all(|row| row.from_your_stick.is_none()));
    }

    #[test]
    fn the_same_box_heard_by_both_machines_is_one_row_until_both_lose_it() {
        let now = Instant::now();
        let mut nearby = Nearby::default();
        nearby.heard(hint(Source::Mac, 1, None), now);
        let mut other = hint(Source::Orchestrator, 1, None);
        other.addresses = vec!["fe80::1".parse().unwrap(), "10.0.0.1".parse().unwrap()];
        assert!(!nearby.heard(other, now));
        let list = nearby.list();
        assert_eq!((list.boxes.len(), list.more), (1, 0));
        assert_eq!(
            list.boxes[0].addresses,
            ["10.0.0.1", "fe80::1"].map(|ip| ip.parse::<IpAddr>().unwrap())
        );
        nearby.gone(Source::Mac, "box-1");
        assert_eq!(nearby.list().boxes.len(), 1);
        nearby.gone(Source::Orchestrator, "box-1");
        assert_eq!(nearby.list(), List::default());
    }

    #[test]
    fn the_label_is_the_one_the_boxs_own_screen_shows() {
        let mut nearby = Nearby::default();
        nearby.heard(hint(Source::Mac, 0, None), Instant::now());
        assert_eq!(nearby.list().boxes[0].label, box_label(&[0; 16]).join("-"));
    }
}
