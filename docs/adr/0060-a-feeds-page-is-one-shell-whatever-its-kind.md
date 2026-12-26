# A feed's page is one shell, whatever its kind

## Status

accepted

> **Amended by ADR 0061.** Collections is no longer a tab: it is a step of Settings, which is now a strip of steps that
> follow the feed's wizard. A Harvest feed's Upstream panel is its Upstream step, and `setup_panel_template` is no
> longer used by any kind core ships. Amended again: a Collections tab is back, only to look at what the feed fills.

## Context

The Feeds listing shows every feed the same way (#939, #943). Each card is a `FeedRow` with the kind, name, catalog,
a health chip, cadence, when the feed next runs, and its last runs or deliveries. A feed's own page did none of that.
There were two pages, each built differently:

- A **pull feed**'s page, which a **Harvest feed** shares, was one long dashboard (`data_feed_detail.html`). It had an
  action bar ("Edit Details", "View Chain", Delete, "Active · runs every N min"), a Fetch activity card and an
  Ingestion activity card, then either the Collections grid or the species' own `setup_panel_template` (Harvest's
  Upstream panel), then Derived Products. Its runs, ingestions, edit form and chain were separate pages with no header
  in common and no way back to the dashboard except the breadcrumb.
- A **push feed**'s page was tabbed: Deliveries, Upload, Senders, Configuration. Each tab had its own address and they
  shared a header of their own (an overdue chip, then catalog, format, type and filename format).

So the same facts appeared in three different ways. A feed's health was shown on its listing card but not on its own
page. Each page carried its own copy of cards, dots and empty states (`gfeed-*`, `pfh-*`) in inline styles.

## Decision

Every feed's page is one **shell**: a shared header and a strip of tabs, each tab with its own address. What changes
with the kind is what each tab holds and which tabs there are.

This shell is the reference **Object page**, the layout `.claude/docs/ui_patterns.md` offers for any page about one
thing.

### 1. The kinds meet at a view-model, not a model

`PushFeed` stays its own model (ADR 0034 §2: someone else starts its activity, so it has deliveries, not runs). The
shell reads a per-kind **feed page** object instead of the feed, in the way the Feeds listing reads `FeedRow`. That
object answers the header's questions and lists the feed's tabs. A Harvest feed is a pull feed with its own tabs and
facts. No shared model base is introduced.

### 2. The header is the listing card, expanded

The header is a panel, the grey-headed one the Collection page's sections are drawn with (`core/css/panel.css`):
the name, kind, health chip and actions in its grey head; the reason as a tinted band right under it; the facts and
the rhythm in its body. The tabs follow the panel, outside it. It shows the same facts as the feed's card on the
Feeds listing, built from the same data and the same partials, so they cannot disagree:

- the kind's icon and label, the name, and the health chip (dashed when the feed is switched off; on the page the
  name keeps its full strength, unlike the listing card's faded one);
- the catalog, linked to its row in the Catalogs tree;
- one line saying **why** the health is what it is, when there is something to say. For a pull feed that is the
  last run's message while it is Failed or Partial. For a push feed it is the overdue text. For a Harvest feed it is
  the upstream refusal. Each was shown somewhere different before: the push feed's separate overdue chip goes, and a
  stopped harvest is now said at the top of its page instead of inside its Upstream panel;
- a slot for facts only one kind has: a push feed's format, type and filename format; a Harvest feed's upstream
  host and the shape it was published as;
- the **rhythm**: a band of the header's body, set off by a rule, holding when the feed runs, so the facts line above says only what the
  feed is. It has three blocks:
  - **Last 20 runs** (or deliveries): taller bars than the listing's marks, oldest first, each a link to its run's
    page or its delivery's timeline. A delivery's bar is coloured by its outcome, as the Deliveries tab colours it,
    so an accepted file whose ingestion failed reads as a failure, on the listing card too.
  - **Last run** (or delivery): its outcome, how long ago, and one line: why it stopped, or what it did; a
    delivery's file.
  - **Next run** (or delivery): it always says something. "In ~2 hours" with the cadence under it; "Running now"
    with the stage it is in (ADR 0031 §10); "Due now"; "Not scheduled" for an inactive feed; "Runs only when
    started" without a schedule; for a push feed "Expected in ~X", "Overdue by X" or "No cadence set".

  The listing card keeps its compact strip and "next run" label: a list needs density, a page has room.

Its actions are the listing card's own "⋯" menu (`_feed_row_menu.html`), plus at most one primary button. That
button is "Run now" for a pull or Harvest feed. A push feed has none; its Upload is a tab. "Re-check upstream" goes
in a Harvest feed's menu.

### 3. The tabs

| Kind    | Tabs, in order                                         | The page opens on |
|---------|--------------------------------------------------------|-------------------|
| Pull    | Runs, Ingestions, Products, Collections, Settings      | Runs              |
| Harvest | Runs, Products, Collections, Settings                  | Runs              |
| Push    | Deliveries, Upload, Senders, Collections, Settings     | Deliveries        |

Three slots are common: **Activity** (Runs, or Deliveries), **Collections** and **Settings**. Each keeps the same
position and job whatever the kind, and the word the kind already uses (ADR 0031, ADR 0034). The tabs between them
belong to one kind. There is no Overview tab: the header already says how the feed is doing, so the feed's address is
its Activity tab.

- **Runs** and **Deliveries** share one list layout: outcome chips with counts over the whole feed, which filter the
  list (as the push feed's Deliveries tab already did), then When, Outcome, What happened, and how long it took or
  how large the file was. Each kind supplies its own rows and its own summary text.
  *Amended (#1079):* When is in UTC and says so, whatever the reader's time zone, as are the pages a row opens: the
  calendar's days are UTC days, and a run opened from one must be listed on it.
- **Ingestions** is a pull feed's stored files being turned into items. A feed that fetches no files
  (`fetches_files = False`, Harvest) has none, and no tab.
- **Products** is the derived products and their chain together. The separate chain page becomes this tab.
- **Collections** shows the same collection card for every kind: name, time resolution, how many Variables, how
  often, Items, and what may be done to it. A species' `setup_panel_template` is **added above** the cards; it no
  longer replaces them. A Harvest feed's Upstream panel is one. A Harvest feed's Variable mapping is the detail under
  its card's Variables, not a separate table.
- **Settings** is the form each kind already has (`data_feed_edit`, `push_feed_edit`), as one tab. A push feed's
  "Configuration" is renamed. Splitting it into several settings tabs, as ADR 0059 does for catalog objects, is a
  later change.

The tab list is declared in core, by each kind's feed page object. A plugin species customises its page through
`setup_panel_template` and the header's facts slot. It cannot add a tab of its own until a plugin needs one.

### 4. Addresses

The existing addresses become the tabs' addresses, so links and bookmarks keep working. `data-feeds/<pk>/` is the
Runs tab, `data-feeds/<pk>/fetch-runs/` redirects to it, and `ingestions/`, `chain/` (Products) and `edit/`
(Settings) are their tabs. The `push-feeds/<pk>/…` addresses stay as they are. Collections had no page of its own,
so it is the one new address of each kind: `data-feeds/<pk>/collections/` and `push-feeds/<pk>/collections/`. A
species whose settings form has an inline table (a Harvest feed's Variable mapping) keeps Wagtail's form at its
viewset's address, drawn inside the shell as its Settings tab.

### 5. Pages under a tab keep the shell

A page reached from a tab is drawn inside the shell, with the header, the strip and its tab marked as the current
one, and a breadcrumb back to the tab's list: a run, a run's recover page, an ingestion run, a derived product's runs,
a collection's add, edit and variables forms, and a Harvest feed's re-check pages. Someone looking at one run never
loses sight of the feed's health.

### 6. One look

The header, the tab strip, the lists, the cards and their empty states are shared partials and one stylesheet. They
use the badges of `core/static/core/css/badges.css` and the Feeds listing's chips and mark colours. The `gfeed-*`
dashboard styles and the push feed's `pfh-*` header styles go.

### 7. In code

The shell's view-model, tabs and partials sit beside the Feeds listing, in `core/views/` and
`core/templates/core/feeds/`. Delivery is one change.

## Consequences

- A feed's page and its card on the listing say the same thing about it, in the same way.
- The pull feed dashboard goes. Its activity counts are the tabs' chip counts, and its Edit, View Chain and Delete
  buttons are now the Settings tab, the Products tab and the menu.
- A Harvest feed's page shows its one collection as a card, like any other feed's, with its Upstream above it.
- A species that relied on `setup_panel_template` to hide the Collections grid now has a panel above the grid.
- A new kind of feed has to write a feed page object to get a page at all; there is no fallback page.
- Splitting Settings into tabs, and letting a plugin add a tab, are left open.

## Alternatives considered

- **Make `PushFeed` a `DataFeed`.** ADR 0034 rejected this. Beat would schedule a feed that never fetches, and
  deliveries would pose as fetch runs. The page needs only a shared view of the two, not a shared model.
- **An abstract model base with the fields both have** (name, catalog, active). It would remove some duplicate
  fields, but the page doesn't need it.
- **Unify only the header and keep the pull feed's dashboard.** The pages under it (runs, ingestions, edit, chain)
  would still have no shared header and no way back except the breadcrumb.
- **An Overview tab with summary cards.** Each card would repeat what the header and the tab counts already say.
- **A hook letting any plugin add a tab.** No plugin needs one yet. `setup_panel_template` covers what the species
  customise today.
- **Three pull requests: shell on Push, then Pull and Harvest, then the pages under the tabs.** Chosen against: the
  pages are one design and are reviewed as one.
