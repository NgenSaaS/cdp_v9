# Zorvek Labs CDP — HTML mock-ups

Open `index.html` in any modern browser. No build step, no server, no network. Fonts fall back to system fonts if Geist/Inter are not installed.

**Everything is mock.** All figures, names and charts are generated sample data. A "MOCK DATA" bar is shown at the foot of every page. Nothing connects to a backend, and no real credentials appear anywhere (sources use `secret://` references shown masked).

## Pages

| File | What it shows |
|---|---|
| `index.html` | Overview hub and tips |
| `command-center.html` | 8 KPIs, ingestion throughput, pipeline execution, source health, data-quality, growth, geography, segments, activity feed |
| `customer-explorer.html` | Nested AND/OR filters, saved searches, column chooser, sorting, 20,000-row virtualised sample, bulk actions, preview drawer |
| `customer-360.html` | Identity header and 11 sections: overview, personal, contact, interactive identity graph, timeline, transactions, behaviour, segments, consent, lineage, source records |
| `segment-builder.html` | Visual nested builder (drag to reorder), live audience estimate with narrowing funnel, preview, generated SQL, publish with consent check |
| `data-sources.html` | Source list with filters and actions, 8-step connection wizard (`#connect`) with masked credentials |
| `pipeline-builder.html` | Pan/zoom canvas, drag-drop nodes, connect/disconnect, config panel, validation, run simulation, undo, history (`#history`), versions (`#versions`) |
| `data-quality.html` | Scores, rules (edit/enable), failed records (reprocess/dismiss), profiling |
| `analytics.html` | Growth, retention, cohort heat-map, LTV, funnels |
| `governance.html` | Field lineage trace, schema registry, classification, policies |
| `monitoring.html` | Service health, latency, error rate, alerts |
| `module.html?m=<slug>` | One shared template for the remaining 19 navigation items |
| `design-system.html` | Colour, type, components, states, keyboard map |

Logo: `assets/zorvek-logo.svg` (on black), `zorvek-logo-transparent.svg`, `zorvek-mark.svg` (icon, also the favicon).

Shared: `styles.css` (tokens + components), `shell.js` (sidebar, top bar, ⌘K, AI panel, overlays), `charts.js` (SVG chart kit).

## Behaviour to try

- `⌘K` / `Ctrl+K` command palette · `⌘J` AI assistant · `/` search · `[` collapse sidebar · `?` shortcuts · `G` then `C/E/P/S/D` to navigate
- AI assistant: ask a suggested prompt; consequential proposals appear as an **Approval required** card. Nothing is applied without Approve.
- Resize below 1100 px and 760 px: nav becomes off-canvas, tables become stacked cards.

## Design rules honoured

Black / neon lime / white palette; **no border-radius anywhere** (enforced in CSS and verified in the browser); no glassmorphism; status is never colour-only (glyph + label); charts are rectilinear (horizontal bars and a tile map instead of donuts and a world map).

## Known gaps

- The logo in `assets/` is a vector re-trace of your 288 px original (`assets/original-logo-288px.jpg`). Curves are approximated polygons, and the tagline is live text in the page font, so it is close to but not pixel-identical to the original. A designer's master vector file would be better if you have one.
- Module pages other than the 12 above use a generic table template.
- Segment SQL mode is read-only; the pipeline run is a simulation.
- Tested in headless Chromium (no JS errors at 1440 px and 700 px). Not tested in Safari/Firefox or with a screen reader.

Zorvek Labs — Powerful Next-Gen Platforms.
