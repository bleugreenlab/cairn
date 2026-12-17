pub fn slugify(name: &str) -> String {
    let lowered = name.to_lowercase();
    let mut slug = String::with_capacity(lowered.len());
    let mut separated = false;
    let mut folded = String::with_capacity(lowered.len());
    let mut lost = false;
    for c in lowered.chars() {
        if is_combining(c) {
            continue;
        }
        if c.is_ascii_alphanumeric() {
            emit(&mut slug, &mut separated, c.encode_utf8(&mut [0; 4]));
            folded.push(c);
        } else if let Some(ascii) = fold(c) {
            emit(&mut slug, &mut separated, ascii);
            folded.push_str(ascii);
        } else {
            lost |= c.is_alphanumeric();
            separated = true;
            folded.push(c);
        }
    }
    if !lost && !slug.is_empty() {
        return slug;
    }
    let hash = format!("{:08x}", fnv1a(folded.trim()));
    if slug.is_empty() {
        hash
    } else {
        format!("{slug}-{hash}")
    }
}

fn is_combining(c: char) -> bool {
    ('\u{300}'..='\u{36f}').contains(&c)
}

fn emit(slug: &mut String, separated: &mut bool, part: &str) {
    if *separated && !slug.is_empty() {
        slug.push('-');
    }
    *separated = false;
    slug.push_str(part);
}

// WHY: `DefaultHasher` output may change between Rust releases, and these
// hashes become persisted definition file names.
fn fnv1a(text: &str) -> u32 {
    text.bytes().fold(0x811c_9dc5, |hash: u32, byte| {
        (hash ^ u32::from(byte)).wrapping_mul(0x0100_0193)
    })
}

fn fold(c: char) -> Option<&'static str> {
    Some(match c {
        'à' | 'á' | 'â' | 'ã' | 'ä' | 'å' | 'ā' | 'ă' | 'ą' => "a",
        'æ' => "ae",
        'ç' | 'ć' | 'ĉ' | 'ċ' | 'č' => "c",
        'ð' | 'ď' | 'đ' => "d",
        'è' | 'é' | 'ê' | 'ë' | 'ē' | 'ĕ' | 'ė' | 'ę' | 'ě' => "e",
        'ĝ' | 'ğ' | 'ġ' | 'ģ' => "g",
        'ĥ' | 'ħ' => "h",
        'ì' | 'í' | 'î' | 'ï' | 'ĩ' | 'ī' | 'ĭ' | 'į' | 'ı' => "i",
        'ĳ' => "ij",
        'ĵ' => "j",
        'ķ' | 'ĸ' => "k",
        'ĺ' | 'ļ' | 'ľ' | 'ŀ' | 'ł' => "l",
        'ñ' | 'ń' | 'ņ' | 'ň' | 'ŉ' | 'ŋ' => "n",
        'ò' | 'ó' | 'ô' | 'õ' | 'ö' | 'ø' | 'ō' | 'ŏ' | 'ő' => "o",
        'œ' => "oe",
        'ŕ' | 'ŗ' | 'ř' => "r",
        'ś' | 'ŝ' | 'ş' | 'š' | 'ſ' => "s",
        'ß' => "ss",
        'ţ' | 'ť' | 'ŧ' => "t",
        'þ' => "th",
        'ù' | 'ú' | 'û' | 'ü' | 'ũ' | 'ū' | 'ŭ' | 'ů' | 'ű' | 'ų' => "u",
        'ŵ' => "w",
        'ý' | 'ÿ' | 'ŷ' => "y",
        'ź' | 'ż' | 'ž' => "z",
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::slugify;
    use crate::is_recipe_id;

    fn is_slug(slug: &str) -> bool {
        !slug.is_empty()
            && slug.split('-').all(|part| {
                !part.is_empty()
                    && part
                        .bytes()
                        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
            })
    }

    #[test]
    fn ascii_names_keep_their_letters_and_collapse_separators() {
        assert_eq!(slugify("DB Reader!"), "db-reader");
        assert_eq!(slugify("Multi   Space"), "multi-space");
        assert_eq!(slugify("  plan_build 2 "), "plan-build-2");
    }

    #[test]
    fn latin_letters_fold_to_ascii_whatever_the_normalization() {
        assert_eq!(slugify("Réviseur"), "reviseur");
        assert_eq!(slugify("Re\u{301}viseur"), "reviseur");
        assert_eq!(slugify("Straße"), "strasse");
        assert_eq!(slugify("Ærøskøbing Łódź"), "aeroskobing-lodz");
        assert_eq!(slugify("İstanbul"), "istanbul");
    }

    #[test]
    fn unfoldable_names_get_a_stable_hash() {
        let japan = slugify("日本");
        assert!(is_slug(&japan), "{japan}");
        assert!(is_recipe_id(&japan));
        assert_eq!(japan, slugify("日本"));
        assert_ne!(japan, slugify("中国"));
        let mixed = slugify("Plan 日本");
        assert!(mixed.starts_with("plan-") && mixed != "plan", "{mixed}");
        assert_ne!(mixed, slugify("Plan 中国"));
        assert_eq!(slugify("Café 日本"), slugify("Cafe\u{301} 日本"));
        assert!(is_slug(&slugify("!!!")));
        assert!(is_slug(&slugify("")));
    }

    #[test]
    fn every_slug_is_lowercase_ascii_words() {
        for name in [
            "Build",
            "--x--",
            "Café Crème",
            "Привет мир",
            "٣ steps",
            "Ω",
            "a\u{301}\u{301}b",
            "x²",
            "Ǆemal",
            "🦀 crab",
        ] {
            let slug = slugify(name);
            assert!(is_slug(&slug), "{name:?} -> {slug:?}");
            assert!(is_recipe_id(&slug));
        }
    }
}
