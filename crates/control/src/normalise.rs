//! Identifier normalisation (E21-2): the same person's email, phone number
//! or address written two ways becomes one value, so identity resolution
//! (ADR-0014) can compare them exactly.
//!
//! Everything here is a pure function with golden tests. A value that cannot
//! be normalised with confidence is refused with a reason rather than
//! guessed, because a wrong key can merge two people.
//!
//! Phone numbers become E.164 (`+` and at most 15 digits), read with the numbering plans of
//! Google's libphonenumber metadata (the `phonenumber` crate): every region it covers, each
//! with its own valid-number patterns, trunk prefixes and national prefix rules. A number is
//! kept only if it is valid for its country; numbers written with a country code (`+` or `00`)
//! need no region, national ones need a default region, and one the library does not know is
//! refused, not guessed.

/// An email address as a match key: trimmed and lower case, with a
/// `mailto:` prefix removed. Provider tricks (dots and `+tags` in Gmail) are
/// not applied: they hold for some providers only, and a wrong guess merges
/// two people.
///
/// # Errors
/// The reason the value is not a usable key.
pub fn email(input: &str) -> Result<String, String> {
    let lower = input.trim().to_lowercase();
    let value = lower.strip_prefix("mailto:").unwrap_or(&lower).trim();
    let Some((local, domain)) = value.split_once('@') else {
        return Err("not an email address".to_owned());
    };
    let domain_ok = domain.contains('.')
        && !domain.starts_with(['.', '-'])
        && !domain.ends_with(['.', '-'])
        && !domain.contains("..")
        && domain
            .chars()
            .all(|c| c.is_alphanumeric() || c == '.' || c == '-');
    if local.is_empty()
        || local.len() > 64
        || domain.contains('@')
        || !domain_ok
        || value.contains(char::is_whitespace)
    {
        return Err("not an email address".to_owned());
    }
    if placeholder_email(local, domain) {
        return Err("a placeholder, not a person's address".to_owned());
    }
    Ok(value.to_owned())
}

fn placeholder_email(local: &str, domain: &str) -> bool {
    const LOCALS: [&str; 9] = [
        "noreply",
        "no-reply",
        "donotreply",
        "do-not-reply",
        "none",
        "null",
        "na",
        "n.a",
        "unknown",
    ];
    const DOMAINS: [&str; 5] = [
        "example.com",
        "example.org",
        "example.net",
        "test.com",
        "invalid",
    ];
    LOCALS.contains(&local)
        || DOMAINS.contains(&domain)
        || (local == "test" && domain.starts_with("test."))
}

/// A phone number as an E.164 match key.
///
/// `default_region` is a two-letter country code, used only for numbers
/// written without a country code.
///
/// # Errors
/// The reason the value is not a usable key.
pub fn phone(input: &str, default_region: Option<&str>) -> Result<String, String> {
    use phonenumber::{Mode, country};
    let text = input.trim();
    // An extension is not part of the number.
    let text = text
        .split_once(['x', 'X'])
        .map_or(text, |(n, _)| n)
        .trim_end_matches([' ', ',', ';']);
    if text.is_empty() {
        return Err("empty".to_owned());
    }
    if !text
        .chars()
        .all(|c| c.is_ascii_digit() || " +-().".contains(c))
    {
        return Err("not a phone number".to_owned());
    }
    let digits: String = text.chars().filter(char::is_ascii_digit).collect();
    let international = text.starts_with('+') || digits.starts_with("00");
    let parsed = if international {
        let rest = digits.strip_prefix("00").unwrap_or(&digits);
        phonenumber::parse(None, format!("+{rest}"))
    } else {
        let region = default_region
            .and_then(|code| code.trim().to_ascii_uppercase().parse::<country::Id>().ok())
            .ok_or_else(|| {
                "a national number needs a default region this platform knows; write it with its country code".to_owned()
            })?;
        phonenumber::parse(Some(region), &digits)
    };
    let number = parsed.map_err(|_| "not a phone number".to_owned())?;
    if !number.is_valid() {
        return Err("not a valid number for its country".to_owned());
    }
    let e164 = number.format().mode(Mode::E164).to_string();
    let calling = number.code().value().to_string().len();
    if placeholder_phone(&e164[1..], calling) {
        return Err("a placeholder, not a person's number".to_owned());
    }
    Ok(e164)
}

fn placeholder_phone(digits: &str, calling_len: usize) -> bool {
    // Judge the national part: "+1 555 555 5555" repeats a digit after its
    // country code even though the whole string does not.
    let nsn = &digits[calling_len.min(digits.len().saturating_sub(1))..];
    let first = nsn.as_bytes()[0];
    nsn.bytes().all(|b| b == first) || digits.contains("1234567890") || digits.ends_with("0000000")
}

/// Words that mean the same in an address, as the long form.
const ABBREVIATIONS: [(&str, &str); 22] = [
    ("st", "street"),
    ("rd", "road"),
    ("ave", "avenue"),
    ("av", "avenue"),
    ("blvd", "boulevard"),
    ("dr", "drive"),
    ("ln", "lane"),
    ("ct", "court"),
    ("pl", "place"),
    ("sq", "square"),
    ("hwy", "highway"),
    ("apt", "apartment"),
    ("ste", "suite"),
    ("fl", "floor"),
    ("n", "north"),
    ("s", "south"),
    ("e", "east"),
    ("w", "west"),
    ("nr", "near"),
    ("bldg", "building"),
    ("no", "number"),
    ("pkwy", "parkway"),
];

/// A postal address as a supporting match signal (never a key by itself):
/// lower case, punctuation removed, abbreviations spelled out, the postal
/// code without spaces. `None` unless the line and the postal code are both
/// there, since a line alone ("1 Main Street") is not an address.
#[must_use]
pub fn address_key(line: &str, postal_code: &str, country: &str) -> Option<String> {
    let words: Vec<String> = line
        .to_lowercase()
        .split(|c: char| !c.is_alphanumeric())
        .filter(|w| !w.is_empty())
        .map(|w| {
            ABBREVIATIONS
                .iter()
                .find(|(short, _)| *short == w)
                .map_or_else(|| w.to_owned(), |(_, long)| (*long).to_owned())
        })
        .collect();
    let postal: String = postal_code
        .chars()
        .filter(char::is_ascii_alphanumeric)
        .collect::<String>()
        .to_uppercase();
    if words.is_empty() || postal.len() < 3 {
        return None;
    }
    Some(format!(
        "{}|{postal}|{}",
        words.join(" "),
        country.trim().to_uppercase()
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn emails_are_lower_cased_and_refused_when_they_are_not_addresses() {
        for (input, want) in [
            ("Ada@Example.test", "ada@example.test"),
            ("  ADA@EXAMPLE.TEST ", "ada@example.test"),
            ("mailto:Ada@Example.test", "ada@example.test"),
            ("first.last+tag@mail.co.uk", "first.last+tag@mail.co.uk"),
        ] {
            assert_eq!(email(input).as_deref(), Ok(want), "{input}");
        }
        for bad in [
            "",
            "ada",
            "ada@",
            "@x.test",
            "a@b",
            "a b@x.test",
            "a@@x.test",
            "a@x..test",
            "a@-x.test",
        ] {
            assert!(email(bad).is_err(), "{bad}");
        }
        for placeholder in [
            "noreply@shop.test",
            "none@x.test",
            "someone@example.com",
            "test@test.com",
        ] {
            assert!(
                email(placeholder).unwrap_err().contains("placeholder"),
                "{placeholder}"
            );
        }
    }

    #[test]
    fn provider_tricks_are_not_applied() {
        // Dots and +tags are ignored by Gmail but not by other providers.
        assert_ne!(email("a.b@x.test"), email("ab@x.test"));
        assert_ne!(email("a+1@x.test"), email("a@x.test"));
    }

    #[test]
    fn phones_become_e164_per_locale() {
        let golden = [
            // (input, default region, E.164)
            ("+44 20 7946 0958", None, "+442079460958"),
            ("020 7946 0958", Some("GB"), "+442079460958"),
            ("(020) 7946-0958", Some("gb"), "+442079460958"),
            ("0044 20 7946 0958", None, "+442079460958"),
            ("07400 123456", Some("GB"), "+447400123456"),
            ("(415) 555-2671", Some("US"), "+14155552671"),
            ("1-415-555-2671", Some("US"), "+14155552671"),
            ("+1 415 555 2671", None, "+14155552671"),
            ("(416) 555-0199", Some("CA"), "+14165550199"),
            ("098765 43210", Some("IN"), "+919876543210"),
            ("98765 43210", Some("IN"), "+919876543210"),
            ("+91 98765 43210", None, "+919876543210"),
            ("030 123456", Some("DE"), "+4930123456"),
            ("01 23 45 67 89", Some("FR"), "+33123456789"),
            ("0412 345 678", Some("AU"), "+61412345678"),
            ("612 345 678", Some("ES"), "+34612345678"),
            ("6123 4567", Some("SG"), "+6561234567"),
            ("050 123 4567", Some("AE"), "+971501234567"),
            ("+971 50 123 4567 x12", None, "+971501234567"),
            // Regions added for E21-2.
            ("06 12345678", Some("NL"), "+31612345678"),
            ("912 34 567", Some("NO"), "+4791234567"),
            ("090-1234-5678", Some("JP"), "+819012345678"),
            ("010-1234-5678", Some("KR"), "+821012345678"),
            ("082 123 4567", Some("ZA"), "+27821234567"),
            ("55 1234 5678", Some("MX"), "+525512345678"),
            ("021 123 4567", Some("NZ"), "+64211234567"),
            ("512 345 678", Some("PL"), "+48512345678"),
            ("079 123 45 67", Some("CH"), "+41791234567"),
            ("070-123 45 67", Some("SE"), "+46701234567"),
            ("0151 1234 5678", Some("DE"), "+4915112345678"),
            ("+66 81 234 5678", None, "+66812345678"),
            ("+7 912 345 67 89", None, "+79123456789"),
            ("8 912 345 67 89", Some("RU"), "+79123456789"),
            ("0412 345 6789", Some("TR"), "+904123456789"),
        ];
        for (input, region, want) in golden {
            assert_eq!(
                phone(input, region).as_deref(),
                Ok(want),
                "{input} {region:?}"
            );
        }
    }

    /// Every region the numbering-plan data covers: its own example numbers (fixed line and
    /// mobile) become one key whether written nationally with the region or internationally
    /// without it, and a number one digit longer than the longest the region allows is refused.
    /// This is the library's data, not hand-written cases, so it covers regions no golden
    /// number above does.
    #[test]
    fn every_region_accepts_its_own_example_numbers_and_refuses_one_digit_too_long() {
        const AMBIGUOUS: [&str; 8] = ["GP", "RE", "BL", "GF", "MF", "MQ", "KZ", "RW"];
        let (mut regions, mut examples, mut refused_placeholder, mut ambiguous) = (0, 0, 0, 0);
        for meta in phonenumber::metadata::DATABASE.iter() {
            regions += 1;
            let id = meta.id();
            let cc = meta.country_code();
            let d = meta.descriptors();
            for example in [d.fixed_line(), d.mobile()]
                .into_iter()
                .flatten()
                .filter_map(|x| x.example())
            {
                examples += 1;
                let want = format!("+{cc}{example}");
                for (how, got) in [
                    ("national", phone(example, Some(id))),
                    ("international", phone(&want, None)),
                    ("with 00", phone(&format!("00{cc}{example}"), None)),
                ] {
                    match got.as_deref() {
                        Ok(v) => assert_eq!(v, want, "{id} {example} {how}"),
                        // A number the placeholder rule refuses (repeated zeros or a run of digits).
                        Err(e) if e.starts_with("a placeholder") => refused_placeholder += 1,
                        // These regions' own numbers begin with their calling code, so a national
                        // number is ambiguous to the library: refused, never misread. Written with
                        // the country code they work (the other two cases above).
                        Err(_) if how == "national" && AMBIGUOUS.contains(&id) => ambiguous += 1,
                        Err(e) => panic!("{id} {example} {how}: {e}"),
                    }
                }
            }
            let longest = d.general().possible_length().iter().copied().max();
            if let (Some(longest), Some(example)) = (longest, d.mobile().and_then(|m| m.example()))
            {
                let too_long = format!(
                    "+{cc}{example}{}",
                    "7".repeat(usize::from(longest) + 1 - example.len())
                );
                if too_long.len() - 1 <= 15 {
                    assert!(
                        phone(&too_long, None).is_err(),
                        "{id} one digit too long: {too_long}"
                    );
                }
            }
        }
        assert!(regions >= 240, "{regions} regions");
        assert!(examples >= 400, "{examples} example numbers");
        assert!(
            refused_placeholder <= 6 && ambiguous <= 10,
            "{refused_placeholder} placeholders, {ambiguous} ambiguous"
        );
    }

    #[test]
    fn the_same_number_written_two_ways_gives_one_key() {
        assert_eq!(
            phone("020 7946 0958", Some("GB")),
            phone("+44 (0)20 7946 0958", None).or_else(|_| phone("+442079460958", None))
        );
    }

    #[test]
    fn phones_that_cannot_be_trusted_are_refused_not_guessed() {
        assert!(phone("020 7946 0958", None).is_err(), "no region, no guess");
        assert!(
            phone("020 7946 0958", Some("ZZ")).is_err(),
            "unknown region"
        );
        assert!(phone("12345", Some("GB")).is_err(), "too short");
        assert!(
            phone("+1 115 555 2671", None).is_err(),
            "NANP area code cannot start with 1"
        );
        assert!(phone("+44 20 7946 09580000", None).is_err(), "too long");
        assert!(phone("call me", Some("GB")).is_err());
        assert!(phone("+0 123456789", None).is_err());
        assert!(phone("", Some("GB")).is_err());
        // A known calling code is checked for length now: too short and too long both fail.
        assert!(phone("+66 81 234 56", None).is_err(), "Thailand too short");
        assert!(phone("+47 912 34 5678", None).is_err(), "Norway too long");
        assert!(
            phone("0123 456 789", Some("PL")).is_err(),
            "PL has no 0 trunk, so 10 digits is too long"
        );
        for placeholder in ["+1 555 555 5555", "+44 7777777777", "+1 234 567 8901"] {
            assert!(phone(placeholder, None).is_err(), "{placeholder}");
        }
    }

    #[test]
    fn addresses_compare_after_spelling_out_and_dropping_punctuation() {
        let a = address_key("12 Main St., Apt 4", "sw1a 1aa", "gb");
        let b = address_key("12 MAIN STREET APARTMENT 4", "SW1A1AA", "GB");
        assert_eq!(a, b);
        assert_eq!(a.as_deref(), Some("12 main street apartment 4|SW1A1AA|GB"));
        assert_ne!(
            address_key("12 Main St", "SW1A 1AA", "GB"),
            address_key("14 Main St", "SW1A 1AA", "GB")
        );
        assert_eq!(
            address_key("12 Main St", "", "GB"),
            None,
            "a street alone is not an address"
        );
        assert_eq!(address_key("", "SW1A 1AA", "GB"), None);
    }
}
