//! The console's theming engine, server side (E36-32): the theme catalogue, the settings a client
//! may choose, how a client's choice is merged with the platform's defaults and locks, and the
//! contrast checks that keep every combination readable.
//!
//! The catalogue is `console/themes.json`, in the Design Tokens Community Group format 2025.10:
//! each theme is a group of colour tokens (`$type: color`, `$value` with `colorSpace`,
//! `components` and `hex`), aliases are `{path.to.token}`, and the console's own settings for a
//! theme (name, light or dark, default font and menu, accent choices) are under `$extensions`.
//! The page reads the same file, so the server and the page never disagree about a theme.
use platform_core::Diagnostic;
use serde_json::{Map, Value, json};
use std::sync::OnceLock;

/// The theme catalogue, as served to the console.
pub const THEMES_JSON: &str = include_str!("console/themes.json");

/// The settings a look is made of.
pub const KEYS: [&str; 6] = ["theme", "font", "accent", "menu", "density", "corners"];
/// Menu styles: dark side menu, light side menu, across the top, or a rail of icons.
pub const MENUS: [&str; 4] = ["side-dark", "side-light", "top", "rail"];
/// Row and control heights: 32, 40 or 48 px rows.
pub const DENSITIES: [&str; 3] = ["compact", "regular", "comfortable"];
/// Corners: square (0 px) or crisp (2 px). Nothing rounder: every theme is sharp.
pub const CORNERS: [&str; 2] = ["square", "crisp"];

/// The themes in the order they are offered.
pub const ORDER: [&str; 5] = ["graphite", "polar", "ledger", "carbon-night", "terminal"];

/// One theme of the catalogue.
#[derive(Debug, Clone)]
pub struct Theme {
    pub id: String,
    pub name: String,
    pub mode: String,
    pub font: String,
    pub menu: String,
    pub accents: Vec<String>,
    /// Each colour token's hex value, aliases resolved.
    pub colors: Map<String, Value>,
}

fn bad(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("appearance", message).with_code("PLAT-LOOK-001")
}

/// The catalogue, read once.
///
/// # Panics
/// When `themes.json` is not a valid catalogue: a build-time mistake that the tests catch.
#[must_use]
pub fn catalogue() -> &'static (Vec<Theme>, Map<String, Value>) {
    static CATALOGUE: OnceLock<(Vec<Theme>, Map<String, Value>)> = OnceLock::new();
    CATALOGUE.get_or_init(|| parse(THEMES_JSON).expect("console/themes.json is a theme catalogue"))
}

fn hex_of(root: &Value, value: &Value, depth: usize) -> Option<String> {
    if let Some(text) = value.as_str() {
        // An alias: {a.b.c} names another token.
        let path = text.strip_prefix('{')?.strip_suffix('}')?;
        if depth > 8 {
            return None;
        }
        let target = path.split('.').try_fold(root, |v, k| v.get(k))?;
        return hex_of(root, &target["$value"], depth + 1);
    }
    value["hex"].as_str().map(str::to_ascii_lowercase)
}

/// Reads a catalogue.
///
/// # Errors
/// A message naming what is wrong.
pub fn parse(text: &str) -> Result<(Vec<Theme>, Map<String, Value>), String> {
    let root: Value = serde_json::from_str(text).map_err(|e| e.to_string())?;
    let groups = root["zorvek"]["themes"]
        .as_object()
        .ok_or("no zorvek.themes group")?;
    let mut themes = Vec::new();
    for (id, group) in groups {
        let ext = &group["$extensions"]["com.zorvek.theme"];
        let mut colors = Map::new();
        for (name, token) in group.as_object().into_iter().flatten() {
            if name.starts_with('$') {
                continue;
            }
            let hex = hex_of(&root, &token["$value"], 0)
                .ok_or_else(|| format!("{id}.{name} has no colour"))?;
            colors.insert(name.clone(), Value::String(hex));
        }
        let text = |k: &str| {
            ext[k]
                .as_str()
                .map(str::to_owned)
                .ok_or(format!("{id} has no {k}"))
        };
        themes.push(Theme {
            id: id.clone(),
            name: text("name")?,
            mode: text("mode")?,
            font: text("font")?,
            menu: text("menu")?,
            accents: ext["accents"]
                .as_array()
                .map(|a| {
                    a.iter()
                        .filter_map(|v| v.as_str().map(str::to_owned))
                        .collect()
                })
                .unwrap_or_default(),
            colors,
        });
    }
    // The order the console offers them in: the default first, light before dark.
    let rank = |id: &str| ORDER.iter().position(|o| *o == id).unwrap_or(ORDER.len());
    themes.sort_by_key(|t| rank(&t.id));
    let fonts = root["zorvek"]["fonts"]["$extensions"]["com.zorvek.fonts"]
        .as_object()
        .cloned()
        .ok_or("no fonts")?;
    Ok((themes, fonts))
}

/// A theme by id.
#[must_use]
pub fn theme(id: &str) -> Option<&'static Theme> {
    catalogue().0.iter().find(|t| t.id == id)
}

fn channel(c: u8) -> f64 {
    let c = f64::from(c) / 255.0;
    if c <= 0.040_45 {
        c / 12.92
    } else {
        ((c + 0.055) / 1.055).powf(2.4)
    }
}

/// A `#rrggbb` colour's relative luminance (WCAG 2.2).
#[must_use]
pub fn luminance(hex: &str) -> Option<f64> {
    let h = hex.strip_prefix('#')?;
    if h.len() != 6 || !h.chars().all(|c| c.is_ascii_hexdigit()) {
        return None;
    }
    let byte = |i: usize| u8::from_str_radix(&h[i..i + 2], 16).ok();
    Some(0.2126 * channel(byte(0)?) + 0.7152 * channel(byte(2)?) + 0.0722 * channel(byte(4)?))
}

/// The WCAG contrast ratio of two colours, 1 to 21.
#[must_use]
pub fn contrast(a: &str, b: &str) -> f64 {
    match (luminance(a), luminance(b)) {
        (Some(x), Some(y)) => (x.max(y) + 0.05) / (x.min(y) + 0.05),
        _ => 1.0,
    }
}

/// The text colour on an accent: white or near-black, whichever reads better.
#[must_use]
pub fn on_accent(accent: &str) -> &'static str {
    if contrast(accent, "#ffffff") >= contrast(accent, "#0b0b0b") {
        "#ffffff"
    } else {
        "#0b0b0b"
    }
}

/// Why an accent cannot be used with a theme, or `None` when it can: links in that colour must
/// read at 4.5:1 on the page and on cards, and text on a button of that colour at 4.5:1.
#[must_use]
pub fn accent_problem(theme: &Theme, accent: &str) -> Option<String> {
    luminance(accent)?;
    let on = |k: &str| theme.colors[k].as_str().unwrap_or("#ffffff").to_owned();
    for (what, ground) in [("the cards", on("surface")), ("the page", on("bg"))] {
        let r = contrast(accent, &ground);
        if r < 4.5 {
            return Some(format!(
                "{accent} on {what} of {} is {r:.1}:1; links and focus need 4.5:1",
                theme.name
            ));
        }
    }
    let r = contrast(on_accent(accent), accent);
    (r < 4.5).then(|| format!("text on a {accent} button is {r:.1}:1; it needs 4.5:1"))
}

/// Checks a set of settings (any subset of [`KEYS`]); returns them tidied.
///
/// # Errors
/// `PLAT-LOOK-001` naming the setting.
pub fn check(
    settings: &Value,
    theme_for_accent: Option<&str>,
) -> Result<Map<String, Value>, Diagnostic> {
    let given = match settings {
        Value::Null => return Ok(Map::new()),
        Value::Object(m) => m,
        _ => return Err(bad("settings are an object")),
    };
    let (_, fonts) = catalogue();
    let mut out = Map::new();
    for (key, value) in given {
        if !KEYS.contains(&key.as_str()) {
            return Err(bad(format!(
                "{key} is not a setting; they are {}",
                KEYS.join(", ")
            )));
        }
        if value.is_null() {
            continue;
        }
        let text = value
            .as_str()
            .ok_or_else(|| bad(format!("{key} is text")))?
            .trim()
            .to_ascii_lowercase();
        let allowed: Vec<String> = match key.as_str() {
            "theme" => catalogue().0.iter().map(|t| t.id.clone()).collect(),
            "font" => fonts.keys().cloned().collect(),
            "menu" => MENUS.iter().map(|s| (*s).to_owned()).collect(),
            "density" => DENSITIES.iter().map(|s| (*s).to_owned()).collect(),
            "corners" => CORNERS.iter().map(|s| (*s).to_owned()).collect(),
            _ => Vec::new(),
        };
        if key == "accent" {
            if luminance(&text).is_none() {
                return Err(bad("accent is a colour written #rrggbb"));
            }
        } else if !allowed.contains(&text) {
            return Err(bad(format!("{key} is one of {}", allowed.join(", "))));
        }
        out.insert(key.clone(), Value::String(text));
    }
    if let Some(accent) = out.get("accent").and_then(Value::as_str) {
        let id = out
            .get("theme")
            .and_then(Value::as_str)
            .or(theme_for_accent)
            .unwrap_or("graphite");
        if let Some(problem) = theme(id).and_then(|t| accent_problem(t, accent)) {
            return Err(bad(problem).with_code("PLAT-LOOK-002"));
        }
    }
    Ok(out)
}

/// The look a workspace gets: the built-in defaults, then (for a client) the platform's client
/// defaults and the client's own choices, except where the platform locks a setting.
#[must_use]
pub fn effective(is_platform: bool, platform: &Value, own: &Value) -> Map<String, Value> {
    let mut look = Map::new();
    for (k, v) in [
        ("theme", "graphite"),
        ("density", "regular"),
        ("corners", "crisp"),
    ] {
        look.insert(k.to_owned(), json!(v));
    }
    let layer = |look: &mut Map<String, Value>, values: &Value, skip: &[String]| {
        for (k, v) in values.as_object().into_iter().flatten() {
            if !v.is_null() && !skip.contains(k) {
                look.insert(k.clone(), v.clone());
            }
        }
    };
    if is_platform {
        layer(&mut look, &platform["settings"], &[]);
    } else {
        let locks: Vec<String> = platform["locks"]
            .as_array()
            .map(|a| {
                a.iter()
                    .filter_map(|v| v.as_str().map(str::to_owned))
                    .collect()
            })
            .unwrap_or_default();
        layer(&mut look, &platform["client_defaults"], &[]);
        // A changed theme takes its own font, menu and accent unless the client chose them.
        if own["settings"].get("theme").is_some_and(|t| !t.is_null())
            && !locks.iter().any(|l| l == "theme")
        {
            for k in ["font", "menu", "accent"] {
                if !locks.iter().any(|l| l == k) {
                    look.remove(k);
                }
            }
        }
        layer(&mut look, &own["settings"], &locks);
    }
    let theme = theme(look["theme"].as_str().unwrap_or("graphite"))
        .or_else(|| theme("graphite"))
        .cloned();
    if let Some(t) = theme {
        look.entry("font").or_insert_with(|| json!(t.font));
        look.entry("menu").or_insert_with(|| json!(t.menu));
        // An accent chosen for another theme that does not read on this one gives way.
        let keep = look
            .get("accent")
            .and_then(Value::as_str)
            .is_some_and(|a| accent_problem(&t, a).is_none());
        if !keep {
            look.insert("accent".to_owned(), json!(t.colors["accent"]));
        }
    }
    look
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every theme meets the contrast rules: text and its second shade at 7:1 (thin type needs
    /// more contrast than WCAG's 4.5:1 minimum), quieter text and status tags at 4.5:1, input
    /// borders at 3:1, and each offered accent passes [`accent_problem`].
    #[test]
    fn every_theme_is_readable() {
        let (themes, fonts) = catalogue();
        assert_eq!(themes.len(), 5, "five themes");
        for t in themes {
            let c = |k: &str| t.colors[k].as_str().unwrap().to_owned();
            let rules = [
                ("text", "surface", 7.0),
                ("text", "bg", 7.0),
                ("text2", "surface", 7.0),
                ("text2", "surface2", 4.5),
                ("muted", "surface", 4.5),
                ("muted", "bg", 4.5),
                ("muted", "surface2", 4.5),
                ("borderStrong", "surface", 3.0),
                ("navText", "navBg", 7.0),
                ("navMuted", "navBg", 4.5),
                ("navText", "navHover", 4.5),
                ("onAccent", "accent", 4.5),
                ("logText", "logBg", 7.0),
                ("okText", "okBg", 4.5),
                ("warnText", "warnBg", 4.5),
                ("badText", "badBg", 4.5),
                ("infoText", "infoBg", 4.5),
                ("planText", "planBg", 4.5),
            ];
            for (fg, bg, min) in rules {
                let r = contrast(&c(fg), &c(bg));
                assert!(r >= min, "{}: {fg} on {bg} is {r:.2}:1, below {min}", t.id);
            }
            assert!(fonts.contains_key(&t.font), "{} font", t.id);
            assert!(MENUS.contains(&t.menu.as_str()), "{} menu", t.id);
            assert!(
                t.accents.contains(&c("accent")),
                "{} offers its own accent",
                t.id
            );
            for a in &t.accents {
                assert_eq!(accent_problem(t, a), None, "{} accent {a}", t.id);
            }
        }
    }

    #[test]
    fn settings_are_checked() {
        assert!(check(&json!({"theme": "polar", "density": "compact"}), None).is_ok());
        assert_eq!(
            check(&json!({"theme": "pink"}), None).unwrap_err().code,
            "PLAT-LOOK-001"
        );
        assert_eq!(
            check(&json!({"corners": "round"}), None).unwrap_err().code,
            "PLAT-LOOK-001"
        );
        assert_eq!(
            check(&json!({"colour": "x"}), None).unwrap_err().code,
            "PLAT-LOOK-001"
        );
        // Pale yellow cannot be read on white.
        assert_eq!(
            check(&json!({"theme": "graphite", "accent": "#ffe066"}), None)
                .unwrap_err()
                .code,
            "PLAT-LOOK-002"
        );
        assert!(check(&json!({"accent": "#ffe066"}), Some("terminal")).is_ok());
    }

    #[test]
    fn a_client_look_follows_the_platform_and_its_locks() {
        let platform = json!({
            "settings": {"theme": "carbon-night"},
            "client_defaults": {"theme": "polar", "density": "compact"},
            "locks": ["corners"],
        });
        let admin = effective(true, &platform, &json!({}));
        assert_eq!(admin["theme"], "carbon-night");
        assert_eq!(admin["menu"], "side-dark");
        let client = effective(false, &platform, &json!({"settings": {}}));
        assert_eq!(client["theme"], "polar");
        assert_eq!(client["density"], "compact");
        assert_eq!(client["font"], "ibm-plex-sans");
        let chose = effective(
            false,
            &platform,
            &json!({"settings": {"theme": "terminal", "corners": "square"}}),
        );
        assert_eq!(chose["theme"], "terminal");
        assert_eq!(chose["font"], "jetbrains-mono");
        assert_eq!(chose["corners"], "crisp", "corners are locked");
        assert_eq!(chose["accent"], "#f2a93b");
    }
}
