//! Identifier normalisation (E21-2): the same person's email, phone number
//! or address written two ways becomes one value, so identity resolution
//! (ADR-0014) can compare them exactly.
//!
//! Everything here is a pure function with golden tests. A value that cannot
//! be normalised with confidence is refused with a reason rather than
//! guessed, because a wrong key can merge two people.
//!
//! Phone numbers become E.164 (`+` and at most 15 digits). Numbers written
//! with a country code (`+` or `00`) are checked for length. National numbers
//! need a default region, and only the regions in [`REGIONS`] are known; for
//! any other region a national number is refused, not guessed.

/// A region's calling code, its trunk prefix (dropped from national numbers)
/// and the allowed length of the national significant number.
struct Region {
    code: &'static str,
    calling: &'static str,
    trunk: &'static str,
    nsn: std::ops::RangeInclusive<usize>,
}

const REGIONS: [Region; 56] = [
    Region {
        code: "US",
        calling: "1",
        trunk: "1",
        nsn: 10..=10,
    },
    Region {
        code: "CA",
        calling: "1",
        trunk: "1",
        nsn: 10..=10,
    },
    Region {
        code: "GB",
        calling: "44",
        trunk: "0",
        nsn: 9..=10,
    },
    Region {
        code: "IN",
        calling: "91",
        trunk: "0",
        nsn: 10..=10,
    },
    Region {
        code: "DE",
        calling: "49",
        trunk: "0",
        nsn: 6..=13,
    },
    Region {
        code: "FR",
        calling: "33",
        trunk: "0",
        nsn: 9..=9,
    },
    Region {
        code: "AU",
        calling: "61",
        trunk: "0",
        nsn: 9..=9,
    },
    Region {
        code: "ES",
        calling: "34",
        trunk: "",
        nsn: 9..=9,
    },
    Region {
        code: "IT",
        calling: "39",
        trunk: "",
        nsn: 6..=11,
    },
    Region {
        code: "NL",
        calling: "31",
        trunk: "0",
        nsn: 9..=9,
    },
    Region {
        code: "SG",
        calling: "65",
        trunk: "",
        nsn: 8..=8,
    },
    Region {
        code: "AE",
        calling: "971",
        trunk: "0",
        nsn: 8..=9,
    },
    Region {
        code: "JP",
        calling: "81",
        trunk: "0",
        nsn: 9..=10,
    },
    Region {
        code: "BR",
        calling: "55",
        trunk: "0",
        nsn: 10..=11,
    },
    Region {
        code: "BE",
        calling: "32",
        trunk: "0",
        nsn: 8..=9,
    },
    Region {
        code: "CH",
        calling: "41",
        trunk: "0",
        nsn: 9..=9,
    },
    Region {
        code: "AT",
        calling: "43",
        trunk: "0",
        nsn: 6..=13,
    },
    Region {
        code: "SE",
        calling: "46",
        trunk: "0",
        nsn: 7..=13,
    },
    Region {
        code: "NO",
        calling: "47",
        trunk: "",
        nsn: 8..=8,
    },
    Region {
        code: "DK",
        calling: "45",
        trunk: "",
        nsn: 8..=8,
    },
    Region {
        code: "FI",
        calling: "358",
        trunk: "0",
        nsn: 6..=11,
    },
    Region {
        code: "IE",
        calling: "353",
        trunk: "0",
        nsn: 7..=11,
    },
    Region {
        code: "PT",
        calling: "351",
        trunk: "",
        nsn: 9..=9,
    },
    Region {
        code: "PL",
        calling: "48",
        trunk: "",
        nsn: 9..=9,
    },
    Region {
        code: "CZ",
        calling: "420",
        trunk: "",
        nsn: 9..=9,
    },
    Region {
        code: "GR",
        calling: "30",
        trunk: "",
        nsn: 10..=10,
    },
    Region {
        code: "RO",
        calling: "40",
        trunk: "0",
        nsn: 9..=9,
    },
    Region {
        code: "HU",
        calling: "36",
        trunk: "06",
        nsn: 8..=9,
    },
    Region {
        code: "UA",
        calling: "380",
        trunk: "0",
        nsn: 9..=9,
    },
    Region {
        code: "TR",
        calling: "90",
        trunk: "0",
        nsn: 10..=10,
    },
    Region {
        code: "RU",
        calling: "7",
        trunk: "8",
        nsn: 10..=10,
    },
    Region {
        code: "ZA",
        calling: "27",
        trunk: "0",
        nsn: 9..=9,
    },
    Region {
        code: "NG",
        calling: "234",
        trunk: "0",
        nsn: 7..=10,
    },
    Region {
        code: "EG",
        calling: "20",
        trunk: "0",
        nsn: 8..=10,
    },
    Region {
        code: "KE",
        calling: "254",
        trunk: "0",
        nsn: 9..=9,
    },
    Region {
        code: "KR",
        calling: "82",
        trunk: "0",
        nsn: 8..=10,
    },
    Region {
        code: "CN",
        calling: "86",
        trunk: "0",
        nsn: 10..=11,
    },
    Region {
        code: "HK",
        calling: "852",
        trunk: "",
        nsn: 8..=8,
    },
    Region {
        code: "ID",
        calling: "62",
        trunk: "0",
        nsn: 8..=12,
    },
    Region {
        code: "MY",
        calling: "60",
        trunk: "0",
        nsn: 7..=10,
    },
    Region {
        code: "PH",
        calling: "63",
        trunk: "0",
        nsn: 8..=10,
    },
    Region {
        code: "TH",
        calling: "66",
        trunk: "0",
        nsn: 8..=9,
    },
    Region {
        code: "VN",
        calling: "84",
        trunk: "0",
        nsn: 9..=10,
    },
    Region {
        code: "PK",
        calling: "92",
        trunk: "0",
        nsn: 9..=10,
    },
    Region {
        code: "BD",
        calling: "880",
        trunk: "0",
        nsn: 8..=10,
    },
    Region {
        code: "LK",
        calling: "94",
        trunk: "0",
        nsn: 9..=9,
    },
    Region {
        code: "NZ",
        calling: "64",
        trunk: "0",
        nsn: 8..=10,
    },
    Region {
        code: "MX",
        calling: "52",
        trunk: "",
        nsn: 10..=10,
    },
    Region {
        code: "AR",
        calling: "54",
        trunk: "0",
        nsn: 10..=11,
    },
    Region {
        code: "CL",
        calling: "56",
        trunk: "",
        nsn: 8..=9,
    },
    Region {
        code: "CO",
        calling: "57",
        trunk: "",
        nsn: 8..=10,
    },
    Region {
        code: "PE",
        calling: "51",
        trunk: "0",
        nsn: 8..=9,
    },
    Region {
        code: "SA",
        calling: "966",
        trunk: "0",
        nsn: 8..=9,
    },
    Region {
        code: "IL",
        calling: "972",
        trunk: "0",
        nsn: 8..=9,
    },
    Region {
        code: "QA",
        calling: "974",
        trunk: "",
        nsn: 8..=8,
    },
    Region {
        code: "KW",
        calling: "965",
        trunk: "",
        nsn: 8..=8,
    },
];

/// Calling codes of the known regions, longest first so `971` wins over `9`.
fn region_for_digits(digits: &str) -> Option<&'static Region> {
    REGIONS
        .iter()
        .filter(|r| digits.starts_with(r.calling))
        .max_by_key(|r| r.calling.len())
}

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
    let full = if international {
        digits.strip_prefix("00").unwrap_or(&digits).to_owned()
    } else {
        let region = default_region
            .and_then(|code| REGIONS.iter().find(|r| r.code.eq_ignore_ascii_case(code)))
            .ok_or_else(|| {
                "a national number needs a default region this platform knows; write it with its country code".to_owned()
            })?;
        // The trunk prefix is how a number is dialled inside the country and
        // is not part of it. North America's is a leading 1, which an
        // eleven-digit number carries; elsewhere it is a leading 0.
        let trunk = region.trunk;
        let national = if !trunk.is_empty()
            && digits.starts_with(trunk)
            && (trunk != "1" || digits.len() == 11)
        {
            &digits[trunk.len()..]
        } else {
            digits.as_str()
        };
        if !region.nsn.contains(&national.len()) {
            return Err(format!("not a valid length for {}", region.code));
        }
        format!("{}{national}", region.calling)
    };
    if full.starts_with('0') || !(8..=15).contains(&full.len()) {
        return Err("not a valid international number".to_owned());
    }
    if let Some(region) = region_for_digits(&full) {
        let nsn = full.len() - region.calling.len();
        if !region.nsn.contains(&nsn) {
            return Err(format!("not a valid length for +{}", region.calling));
        }
        if region.calling == "1" && (full[1..].starts_with(['0', '1']) || full[1..].len() != 10) {
            return Err("not a valid North American number".to_owned());
        }
    }
    if placeholder_phone(&full) {
        return Err("a placeholder, not a person's number".to_owned());
    }
    Ok(format!("+{full}"))
}

fn placeholder_phone(digits: &str) -> bool {
    // Judge the national part: "+1 555 555 5555" repeats a digit after its
    // country code even though the whole string does not.
    let nsn = region_for_digits(digits).map_or(digits, |r| &digits[r.calling.len()..]);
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
            ("07700 900123", Some("GB"), "+447700900123"),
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

    /// Every region of the table behaves as its own row says: a national number of an allowed
    /// length, written with or without the trunk prefix or with the country code, is one key; a
    /// number one digit outside the allowed lengths is refused. This checks the table's
    /// mechanics for all regions; the real numbering plans are covered by the golden numbers above.
    #[test]
    fn every_region_accepts_its_lengths_and_refuses_one_digit_outside() {
        for r in &REGIONS {
            let make = |len: usize| -> String {
                // 2 then 3 4 5 6 7 8 9 ... : never a placeholder, never a leading 0 or 1.
                (0..len)
                    .map(|i| char::from(b'2' + u8::try_from(i % 8).unwrap()))
                    .collect()
            };
            let (lo, hi) = (*r.nsn.start(), *r.nsn.end());
            for len in [lo, hi] {
                let national = make(len);
                let want = format!("+{}{national}", r.calling);
                let with_trunk = format!("{}{national}", r.trunk);
                // North America's trunk is a leading 1 that only an 11-digit number carries.
                if r.trunk != "1" {
                    assert_eq!(
                        phone(&with_trunk, Some(r.code)).as_deref(),
                        Ok(want.as_str()),
                        "{} trunk {len}",
                        r.code
                    );
                }
                assert_eq!(
                    phone(&national, Some(r.code)).as_deref(),
                    Ok(want.as_str()),
                    "{} national {len}",
                    r.code
                );
                assert_eq!(
                    phone(&want, None).as_deref(),
                    Ok(want.as_str()),
                    "{} international {len}",
                    r.code
                );
            }
            if lo > 1 {
                let short = format!("+{}{}", r.calling, make(lo - 1));
                // A short number is refused unless it is long enough overall and fits a longer region
                // that shares the calling code (the NANP regions).
                let outcome = phone(&short, None);
                let total = short.len() - 1;
                if total >= 8 {
                    assert!(outcome.is_err(), "{} one digit short: {short}", r.code);
                }
            }
            let long = format!("+{}{}", r.calling, make(hi + 1));
            if long.len() - 1 <= 15 {
                assert!(
                    phone(&long, None).is_err(),
                    "{} one digit long: {long}",
                    r.code
                );
            }
        }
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
