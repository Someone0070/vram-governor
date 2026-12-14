# Admin console UI guide

How to add to the admin console (`web/ui/src/admin.tsx` and the files it imports) so new
work looks and reads like the rest of it. It is derived from the code as it is; when the code
and this guide disagree, fix one of them in the same change.

Stack: React + TypeScript + Vite, plain CSS. No component library and no CSS framework.
The design system is the `c-*` classes in `web/ui/src/console.css`, built on the tokens
defined on `.vg-admin` in `residency.css`.

## 1. Where things go

| Place | What belongs there | What does not |
| --- | --- | --- |
| Farm (`#farm`, `FarmPage`) | Glanceable status: the strip, "Needs attention", one rig box per rig, "Calibrating now" (only while a run is active), running jobs | Controls of any kind. A rig box may carry at most one extra small `c-pill` chip (for example `Burst · off`, `Recovery · watching`), and only when the feature is set up on that rig |
| Rig page (`#rig/<id>/<tab>`, `RigPage`) | Everything about one rig, in tabs | Farm-wide summaries |
| Fleet, Jobs, Models | Cross-rig tables and reports, read-only by default. Jobs repeats "Calibrating now" above the job table while a run is active | Per-card or per-rig controls. Show the current value as text and say where to change it |
| Settings | Farm-wide config views, credentials, join codes for adding a rig ("Add a rig"), route policies, incidents | Anything that belongs to one rig |

Rig tabs (`rigTabs` in `rig.tsx`) and what each holds:

| Tab | Holds |
| --- | --- |
| Stats | Live numbers, per-GPU rows (`GPURow`), watt split, graphs |
| Models | Routes on the rig, per-route runtime controls (`RuntimeControlCard`), load history |
| Jobs | `JobTable` for this rig |
| Logs | Agent, scheduler and command log lines |
| Hardware | Read-only facts per GPU and host (`c-kv`) |
| Power & control | Every rig or card control: Power (burst mode, power on, shut down, restart, cut power), Control (use for work, unload all, refresh agent), Card reservations, Hang recovery status, Wall plug readings |
| Calibration | The active calibration run with per-model live speed (parallel requests, output and prompt tok/s, per stream) and the speed curve measured so far (polled every 5 s while one runs), recent runs with outcome and duration, and per-model results (tok/s, slots, placement, why a model did not fit, and an expandable speed curve with its peak marked) (`calibration.tsx`). Stats and Jobs show the same "Calibrating now" row while a run is active, so GPU load and power are explained |
| Set up | Runtime packs (speech, language models, ComfyUI) with install progress, setup runs that copy chosen models (per-model copy bars) and install packs or add models to installed ones, recent runs, per-pack install and remove (`setup.tsx`) |

Rules:
- A control for one rig or one card lives on that rig's page. Per-rig and per-card controls go
  on Power & control; per-model and per-route controls go on Models.
- Clicking a rig box opens the rig; do not add buttons inside a rig box (it is a `<button>`).
- The rig page header shows state only (`c-pill` plus a static `c-toggle`), never actions.
- Shared power logic lives in `power.tsx`; shared dialogs and fetch helpers in `common.tsx`.
- While a rig calibrates, its state pill reads "Calibrating" (`p-wait`) and job blockers name the rig
  in plain words (`plainBlocker` in `jobs.tsx`), not the node id.
- Adding a rig starts in Settings (join codes); the farm's dashed "Add a rig" box only links there.
  Packs and models for a rig are chosen on its Set up tab.

## 2. Components

All in `console.css`. Use these before writing any CSS.

| Need | Use | Notes |
| --- | --- | --- |
| Page title row | `c-head` with `h1` + `c-sub`, actions on the right in `c-actions` | One `h1` per page |
| Section | `section.c-card` > `div.c-card-h` (`h2` + `c-sub` or a pill on the right) | Body goes straight in the card; padded bodies use `c-pad`, `c-kv`, `c-ctl-row` or a table |
| Card footer note | `c-card-f` | Mono, quiet. Notes like "In this state since …" |
| Collapsible section | `details.c-card.c-details` with a `summary` | For long, rarely used lists |
| Two-column layout | `c-two` | Auto-fits cards at 440px min. Every rig tab with several cards uses it |
| Rig box (farm) | `button.c-rig` with `c-rig-h`, `c-rig-gpus`, `c-rig-f`; pills stacked in `c-rig-pills` | `off` modifier dims an offline rig |
| Headline numbers | `c-strip` of up to 6 cells, each `c-lbl` + `c-big` (unit in `<small>`) | Collapses to 3 then 2 columns |
| Small label | `c-lbl` | 10px mono uppercase; above a number or field |
| Secondary text | `c-sub` (12px muted), `c-muted`, `c-mono` (12px mono quiet) | |
| Status | `c-pill` + tone | See tones below |
| Tag, GPU id, small link | `c-chip`, `c-chip link` for clickable | Not a status |
| Progress or share | `c-bar` > `i` with width %; `v`, `c`, `a` modifiers for violet, cyan, amber | Use `Bar` in `rig.tsx` |
| Primary button | `c-btn` | The single main action in a dialog or form |
| Secondary button | `c-btn ghost` | Default for row actions |
| Dangerous button | `c-btn danger` | Wall cut, revoke, anything that loses work |
| On/off setting | `button.c-toggle` (add `off` when off), text "On"/"Off" + `<i/>` | `c-toggle static` for display only |
| Choose one of a few views | `c-seg` with `button.on` | Filters, ranges, objective |
| Choose a value | `select.c-select` | Value changes that need a confirm open `ConfirmDialog` from `onChange` and keep the select controlled |
| Setting row | `c-ctl-row`: left `<div><b>Label</b><p>One-line effect</p></div>`, right the control | The pattern for every control on Power & control |
| Facts list | `c-kv`: alternating `<span>label</span><b>value</b>` | Missing values read "not reported" |
| Attention or list row | `c-attn`: pill, text, optional ghost button | |
| Table | `div.c-scroll` > `table.c-tbl`; `tr.c-click` for clickable rows; `c-wide` for a wide column | Headers are short nouns |
| Tabs | `c-tabs` with `button.on`; count badge `span.n` (`n warn` for problems) | Only the rig page has tabs |
| Empty state | `c-empty` | One sentence saying what is missing and, if useful, what makes it appear |
| Inline result | `c-good` / `c-bad` in a `p` (add `c-pad` inside a card) | |
| Page-level error | `p.c-bad.banner` | |
| Confirmation | `ConfirmDialog` from `common.tsx` (`c-dialog-bg`, `c-dialog`) | See section 4 |

Pill tones:

| Class | Colour | Means |
| --- | --- | --- |
| `p-run` | green | Working or healthy: busy, on, ready, watching |
| `p-wait` | amber | In progress or needs a look: draining, powering on, partial, backlog |
| `p-idle` | grey | Off, idle, not set up, nothing to do |
| `p-fail` | red | Offline, failed, unknown or unsafe state |
| `p-split` | violet | A job split across several GPUs; do not reuse for other meanings |

Pills are uppercased by CSS: write them in sentence case in the source.

Do not use for new work: the `vg-*` classes from the first console (`vg-panel`, `vg-quiet`,
`vg-stat`, `Panel`, `StatCard` in `controls.tsx`). They are kept, restyled under `.c-root`, for
older components. `style.css` and its bare `button`, `.status` and `Status` belong to the chat
and activity pages; in the console use `c-pill` for new status display.

## 3. Tokens

Defined on `.vg-admin` (`residency.css`), with console overrides on `.c-root` (`console.css`).

| Token | Value | Use |
| --- | --- | --- |
| `--bg` | `#0b0d10` | Page, input background |
| `--panel` | `#111419` | Cards, rig boxes, dialogs |
| `--panel2` | `#161a21` | Row hover |
| `--line` | `#272b33` | Every border and divider |
| `--text` | `#f4f4f5` | Primary text |
| `--quiet` | `#a1a1aa` | Secondary text, ghost buttons |
| `--muted` | `#71717a` | Labels, subtitles |
| `--indigo` | `#6366f1` | Primary button, focus ring, bars |
| `--violet` | `#8b5cf6` | Active tab, VRAM bars, split jobs |
| `--cyan` | `#22d3ee` | Temperature, log levels |
| `--green` | `#34d399` | Good, running |
| `--amber` | `#f59e0b` | Waiting, warning |
| `--red` | `#f87171` | Failure, danger |
| `--mono` | JetBrains Mono, Cascadia Mono, Consolas | Numbers in labels, ids, footers |

Tone borders and fills are fixed hex pairs in `console.css` (green `#065f46`/`#022c22`, amber
`#78350f`/`#2a1a05`, red `#7f1d1d`/`#2a0a0a`, chip fill `#1f232b`). Reuse those pairs; do not invent
new ones. GPU series colours come from `gpuColors` in `rig.tsx`.

Spacing: card headers and rows `14px 16px`; footers `10px 16px`; page grid gap 18px; farm grid
gap 16px; action gaps 8px; header-to-control gap 12px. Radius: 10px cards and dialogs, 8px
buttons, inputs and segments, 99px pills, 5px chips, 3px bars.

Type scale: base 14px. `h1` 22px, `h2` 15px, `c-big` 22px, rows and tables 13px, `c-sub` 12px,
mono footers 11px, `c-lbl`, pills and table headers 10px mono uppercase. Numbers are tabular
(`font-variant-numeric` on `.c-root`).

Theme: the console is dark only. There is no light theme or `prefers-color-scheme` rule. Build
with the tokens so a light theme can be added in one place later; never hard-code white
backgrounds or dark-on-light text.

New CSS: only when no class above fits. Name it `c-<thing>`, put it in `console.css` next to its
neighbours, and use the tokens and spacing above. Note `.c-root button{background:none}`
outranks single-class rules; button styles that set a background need `.c-root` in the selector
(as `.c-root .c-btn` does).

## 4. Confirming dangerous actions

Use `ConfirmDialog` (`common.tsx`) for anything that switches hardware, interrupts or drains work,
or changes where work may run. `window.confirm` is legacy (Settings revoke); do not add more.

What the dialog shows, in order:
1. Title as a question with the target named: "Cut power to rig-a now?", "Reserve gpu0 (RTX 3090) for ComfyUI?"
2. The exact effect in bold, one or two sentences, including delays ("then switches the wall plug off 1 min later").
3. Running work affected, with the count: "2 running jobs on rig-a will finish first." / "will be interrupted."
4. Any side effect on automation ("Burst automation stays paused until you change the power mode again.").
5. `typeToConfirm={name}` only for irreversible cuts (the immediate wall cut). Not for reversible changes.
6. Buttons: "Cancel" (ghost) and a confirm button labelled with the verb ("Cut power", "Reserve"), `danger` when work can be lost.

Behaviour: Escape and a backdrop click cancel unless a request is in flight; the confirm button
shows "Working…" while busy; errors appear inside the dialog in plain words (see `plain()` in
`power.tsx`). Create an `Idempotency-Key` with `crypto.randomUUID()` when the dialog opens and
reuse it for retries from the same dialog.

## 5. Copy and language

- Labels, headings, buttons and options are short and sentence case: "Unload all models", "Use for work", "Cut power now".
- Card subtitles (`c-sub` in `c-card-h`) are lowercase fragments joined by " · ": "across the whole farm · tok/s measured live".
- Row descriptions are one plain sentence about the effect: "Frees VRAM without stopping new work."
- Plain words over internal names. Never show raw enum values (`shutdown_soft_then_plug`, `always_on`, `boot_grace`) or config keys (`control_enabled`, `poweroff_ssh`) in visible text. Map them to words in one table next to the component (`powerPhases`, `recoveryPhases`, `reasons` in `power.tsx`).
- When something is unavailable, say what is missing in plain terms: "The wall plug is read-only: the controller config does not allow switching it." Pointing at "the controller config" is fine; naming its keys is not.
- Server error text goes through a plain-language mapping before display.
- No exclamation marks. No "please". No marketing words. Address the action, not the user.
- Missing values: "–" for a missing number in a strip, table or box; "not reported" in `c-kv`; "never" for a time that has not happened.
- Units: space before the unit, as written by the existing code: "350 W", "24 GB", "1.2 kWh", "12 tok/s", "60 s", "1 min", "24 h"; no space for "%" and "°C".
- Numbers: `tps()` for token rates (1 decimal below 100, "1.2K" above 999), `gb()` for memory, `kTokens()` for context sizes, `Math.round` for watts and temperatures.
- Times: `when()` for date and time, `timeOf()` for a 24-hour time of day, `clock()` for durations ("1:23", "~4:05" for an estimate), `duration()` for uptime ("3d 4h").
- Counts agree with their noun: "1 job", "2 jobs".
- Empty states say what is missing and when it will appear: "No model loads recorded yet."

## 6. Before you ship

- [ ] `npm run build` in `web/ui` passes (it runs `tsc --noEmit` first) and the rebuilt `web/ui/dist` is part of the change.
- [ ] Controls for one rig or card are on that rig's page, in the right tab. The farm shows status only.
- [ ] Every element uses an existing `c-*` class where one fits; no new `vg-*` classes; no inline colours.
- [ ] Any new CSS is in `console.css`, named `c-*`, and uses only the tokens, tone pairs, spacing and radii above.
- [ ] Dangerous actions go through `ConfirmDialog` with the effect, the running jobs affected, and a typed name only for irreversible cuts.
- [ ] No raw enum values, config keys or unformatted server errors in visible text.
- [ ] Copy follows section 5: sentence case, plain words, units and time helpers, no exclamation marks.
- [ ] Works at phone width (cards stack, tables scroll in `c-scroll`) and in the dark theme. Nothing assumes a light background.
- [ ] Old CSS and components made unused by the change are deleted.
- [ ] No secrets, IP addresses, hostnames or personal names in code, copy or docs.
