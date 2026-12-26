# The full console, as built

`index.html` is a gallery of every page of the console (`pipeline-cli serve`, address `/console`): 32 pages in three groups, Workspace, Data management and Data. Open it in a browser; there is no build step and no network.

These are real renderings, not designs. `scripts/console-shots.py` captured them in headless Chrome against a scratch platform filled by `scripts/seed_demo.py` (invented names, masked e-mail addresses, `secret://` references only), with a few pipelines run through a worker and two extra customers (`acme`, `globex`). Capture again after any console change:

    CDP_URL=http://127.0.0.1:8080 CDP_API_TOKEN=... scripts/console-shots.py mockups/console

Several pages (Approvals, Requests, Erasures, Exports, Traits, Vector Sync, Data Contracts) show their empty state because the scratch platform has nothing in them.

What the pictures do not show: the sign-in page with an organisation account (see the older set in `mockups/`), light and dark mode side by side, the connect wizard past its first step, pages for roles the capture token does not have (it is an admin token, so every page is shown), and the pages of a customer other than `default`. Data volumes are small; nothing here says how the console looks with large data.

The hand-drawn pages in `zorvek` and `zorvek_v0.1.0` are unchanged. They are mock-ups of an earlier design and show ten modules; this folder shows the console that exists.
