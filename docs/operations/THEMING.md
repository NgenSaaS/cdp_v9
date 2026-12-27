# Theming the console (E36-32)

Every client chooses how its console looks, and the platform admin chooses how the admin console looks. Each client's look is one of five themes with a font, an accent colour, a menu style, a density and corners. The platform admin also sets what clients start with and can lock any setting.

These rules hold in every theme and combination:

- **Thin type.** Text is weight 350 on light themes and 380 on dark ones. Labels are 450, headings 400, large figures 300. Nothing is heavier than 500.
- **Sharp shapes.** Corners are 0 or 2 px. Surfaces are flat, with no shadows. A selected card is marked by a 1 px inset line in the accent colour.
- **Readable colour.** Thin strokes need more contrast than regular ones, so text and secondary text are at least **7:1** against their background. Quieter text and status tags are at least 4.5:1, and input borders 3:1.
- **Enforced checks.** `cargo test` (`appearance::tests::every_theme_is_readable`) checks every theme against these numbers. A custom accent is accepted only if it reads at 4.5:1 on the page and cards, and if text on it does too.

## The logo

The console uses the Zorvek Labs logo the product owner supplied, not a redrawing. The files are in `console/brand/` and served from `/console/brand/` (see its README):

- **Menu:** the Z mark and the "zorvek Labs" wordmark. A dark menu shows them in white and lime (#adf52e), as in the original. A light menu (Polar, or "side menu, light") shows them in ink and a darker lime (#437800), so they stay visible on white. The page picks the version from the menu's background.
- **Icon rail:** the mark alone.
- **Sign-in page:** the original logo with its tagline.
- **Browser tab:** the mark on black, as in the original.
- **Accent colours:** the dark themes offer the brand lime (#adf52e), and the light themes offer the darker lime (#437800), which reads at 5.35:1 on white.

The files come from a 288 px image, which is sharp at the sizes the console uses. A vector version from the original artwork would be sharper at large sizes; it can replace the files without code changes.

## The five themes

| Theme | Light or dark | Default font | Default menu | Accent | Meant for |
|---|---|---|---|---|---|
| **Graphite** (the default) | light | Inter | side, dark | teal `#0a7766` | long sessions; neutral |
| **Polar** | light | IBM Plex Sans | side, light | blue `#1d5bd8` | dense tables, maximum clarity |
| **Ledger** | light, warm | Source Sans 3 | side, dark (ink) | indigo `#3d3fb0` | finance and audit work |
| **Carbon Night** | dark | Inter | side, dark | mint `#2cc6a4` | operations rooms, night shifts |
| **Terminal** | dark, true black | JetBrains Mono | icon rail | amber `#f2a93b` | engineers who live in logs |

Each theme offers five accent colours. All of them pass the rules above on that theme.

## What a client can change

| Setting | Choices |
|---|---|
| Theme | `graphite`, `polar`, `ledger`, `carbon-night`, `terminal` |
| Font | `inter`, `ibm-plex-sans`, `geist`, `source-sans-3`, `manrope`, `jetbrains-mono`, `system` |
| Accent | one of the theme's five, or any `#rrggbb` that passes the contrast check |
| Menu | `side-dark`, `side-light`, `top` (wraps onto a second line when needed), `rail` (icons; names stay in the page for screen readers and show as tooltips) |
| Density | `compact` (32 px rows), `regular` (40), `comfortable` (48). Header rows and table rows have the same height, and every control is at least 24 px (WCAG 2.2 target size) |
| Corners | `square` (0 px), `crisp` (2 px) |

The fonts are latin subsets of variable fonts under the SIL Open Font License (`console/fonts/LICENSES.md`), 236 KB together. The platform serves them itself, and the content security policy allows fonts from the platform only. `system` uses the operating system's font at its regular weight, because a system font may have no 350 weight and fall back to a hairline one.

## Who sets what

- **A client's admin** sets the client's look on **Govern → Appearance**, through `PUT /v1/appearance?workspace=<client>`. Everyone in the client sees it from their next page.
- **Engineers, operators and viewers** see the page and a preview but cannot save.
- **The platform admin** uses **Platform → Appearance** (`PUT /v1/appearance?workspace=default`) to set:
  - the admin console's look (`settings`);
  - what clients start with (`client_defaults`);
  - which settings clients may not change (`locks`).
- **Locks.** A client asking to change a locked setting gets 403 `PLAT-LOOK-003`, and the console shows that setting as set by the platform.
- **How the look is worked out**, in this order:
  1. built-in defaults (Graphite, regular, crisp);
  2. the platform's client defaults;
  3. the client's own choices, except locked ones.

  A client that picks another theme gets that theme's font, menu and accent unless it chose them too. An accent that would not read on the new theme gives way to the theme's own.
- **Audit and keys.** Every change is audited as `appearance.change` with the settings. A client's key reads only its own client's look.

## How it works

- **Theme catalogue.** The themes live in `console/themes.json`, in the Design Tokens Community Group format 2025.10:
  - each theme is a group of `color` tokens, written as `{colorSpace: "srgb", components, hex}`;
  - `focus` is an alias of `accent`;
  - the theme's name, light or dark mode, default font and menu, and accent choices are under `$extensions["com.zorvek.theme"]`.
- **Shared by server and page.** The server includes the same file to check settings and contrast, and the page fetches it from `/console/themes.json`.
- **Three token tiers:**
  - the theme's colours (reference);
  - CSS custom properties such as `--surface`, `--ink`, `--brand` and `--row` (semantic);
  - component rules in `app.css`, which use only those properties.
- **Applying a look.** The page sets the colour properties on `<html>`, plus `data-mode`, `data-menu`, `data-density`, `data-corners` and `data-font`. It keeps the last look in the browser, so the next visit paints in it at once.
- **High contrast.** With the operating system's "increase contrast" setting (`prefers-contrast: more`), quiet text and lines take their stronger shades.
- **Numbers.** All figures use tabular (fixed-width) digits. A table column whose every filled cell is a plain number is right-aligned, header included.

## Tests

- `appearance::tests` checks:
  - every theme's contrast pairs;
  - each offered accent;
  - setting validation;
  - how defaults, client choices and locks merge.
- `tests/appearance.rs` runs against a real server and PostgreSQL. It covers:
  - the catalogue, the fonts and the `font-src` policy;
  - defaults;
  - the platform's look, client defaults and locks;
  - an engineer refused;
  - a lock holding;
  - an unreadable accent refused;
  - another client's look out of reach;
  - the audit entry.
- The console smoke test, in a real browser:
  - picks Polar and sees the page change at once;
  - saves with compact density and checks the look, including the font, after a reload;
  - checks that no text on the page is heavier than 500 and no card, button, field or tag has a corner over 2 px.

Not tested: a client admin signed in through the organisation's sign-in saving a look. The tests use the platform token on the client's workspace, which goes through the same code path.
