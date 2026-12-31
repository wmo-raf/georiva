# UI patterns: page layouts for the admin

Read this before designing or proposing a new admin page or screen. Pick one of the layouts below and say which, rather
than inventing a new arrangement. `template_conventions.md` covers the building blocks these layouts are made of (page
base, panels and cards, colours); this file covers which layout a page is.

## Choosing a layout

| The page is for… | Layout | Reference |
|---|---|---|
| one thing people watch and act on | **Object page** | a feed's page (ADR 0060); a derived product's page |
| many things of a kind, to scan and pick from | **Card listing** | the Feeds listing |
| things nested inside each other | **Tree** | the Catalogs index; the Download access page |
| changing one thing, one concern at a time | **Settings tabs** | a Collection's Settings (ADR 0059) |
| creating something, step by step | **Wizard** | the Harvest Feed Wizard |

A surface often combines them: a Card listing's card opens an Object page; an Object page's Settings tab is Settings
tabs; its ⋯ menu or empty state starts a Wizard. Name each part by its layout when proposing one.

**What a Wizard set up is changed on the Object page's Settings, laid out as the wizard's steps** (ADR 0061): one step
per wizard step, with the wizard's words and order, then what the wizard did not ask. A person who set a thing up
through a wizard finds every answer again under the thing, never on another object's page.

If none fits, say so and say why before building something else; if the new page breaks a layout on purpose, that
choice is worth an ADR.

## Object page

The page for **one thing**: a feed, a derived product; a collection, catalog, organisation or sender could be one.
What every kind shares is core's: `core/views/object_page.py` (`ObjectPage`, `Tab`, `Fact`, `activity()`,
`shell_context`), `core/templates/core/object_page/` (`base.html`, `_header.html`, `_activity_list.html`,
`_activity_views.html`, `_collection_cards.html`) and `core/static/core/css/object_page.css` (`gr-object-*`). A kind
builds its `ObjectPage` (a subclass, for what only it has) and a base template extending `core/object_page/base.html`.
References: a feed's page (ADR 0060) — `core/views/feed_page.py`, `core/templates/core/feeds/page/`, its rhythm
band in `feed_page.css` — and a derived product's (ADR 0066 §21) — `processing/views/product_page.py`,
`processing/templates/georivaprocessing/products/`.

Four parts, top to bottom:

1. **Header panel** — a `gr-panel` (`core/static/core/css/panel.css`):
   - **Head** (the grey strip): the kind's icon, the name, the kind's label, the status chip; then, right-aligned,
     **at most one** primary action (`ObjectPage.primary`, a link or a POST) and the ⋯ menu (`menu_template`).
     Everything else the thing can do goes in the menu or a tab.
   - **Alert band** (`gr-panel__alert`, `--note` for amber): one line saying why the status is what it is, **only
     when there is something to act on**. A healthy thing has none.
   - **Facts** (the body): what the thing is — its parent linked, its source, its format. Never how it is doing.
   - **Status band** (`gr-panel__band`, `band_template`), optional: how it is doing, set off by a rule. A feed's is
     its rhythm: last
     runs as bars that link to each, the last one in words, and what happens next — which it always says
     ("Not scheduled", never a blank).
2. **Tab strip** — `core/templates/core/settings/_tab_strip.html` with `strip_label`. **Each tab has its own
   address**; the first tab is the object's own address. A kind of object declares its tabs in one place
   (a feed's `_pull_tabs` / `_push_tabs`, a product's `tabs`); a kind with nothing for a tab leaves it out rather
   than showing it empty.
3. **Tab bodies**, made of a few parts only:
   - panels (`gr-panel`), e.g. Harvest's Upstream;
   - an **activity list**: outcome chips that count the whole set and filter it (`?outcome=`), then a listing table
     of When / Outcome / What happened / a figure, paginated (`?p=`) — `core/object_page/_activity_list.html` with
     `object_page.activity()`. `?day=YYYY-MM-DD` narrows it, chips too, to one UTC day, shown as a chip clearing it;
     When is in UTC and says so, whatever the reader's time zone;
   - a **month calendar** of the same activity, behind a List | Calendar switch (`?view=calendar&month=YYYY-MM`,
     `_activity_views.html`): one square a day, its colour how the day went and its strength how busy it was against
     the schedule, a cross on a failed day and a dot on a mixed one; hovering says what the day held, clicking opens
     the list at that day. The component is core's — `core/views/month_calendar.py` judges and lays out days from
     each day's tally of outcomes, `core/templates/core/calendar/_month.html`, `core/static/core/css/calendar.css`;
     what a day holds is its caller's (a feed's: `core/views/feed_calendar.py`). Another calendar brings its own
     outcomes and their groups, not a new way of judging a day;
   - a grid of **cards**, one per thing it holds — `gr-object-cards` / `gr-object-card`, or
     `core/object_page/_collection_cards.html` for collections being set up (a feed's Collections step). A tab that only
     shows them (a feed's Collections tab, `core/views/feed_collections.py`) links each to its page, and has one button
     to where they are changed;
   - an **empty state** that says what would fill it (`gr-object-empty`).
4. **Pages under a tab** — one run, a form, a confirmation — keep the header panel and the tab strip, with their tab
   marked current and the breadcrumbs running through it (`shell_context(..., trail=[...], title=...)`). The ⋯ menu
   only navigates: a change offered there (a product's Pause) asks first, on such a page.

Rules: the status chip and status band are the listing card's own data and partials, so the page and its card cannot
disagree. A form drawn by Wagtail's own views (a species' settings) goes inside the shell, with Wagtail's header
removed (`sources/templates/georivasources/feed_settings_viewset.html`).

A thing with little to watch can be the short form: one scrolling page of read-only panels, no tabs, one "Settings"
button — the Collection page (`core/templates/core/collection_items.html`).

## Card listing

Many things of a kind, to scan, filter and open. Shared pieces in core; the Feeds listing is the reference user
(`core/views/feeds.py`, `core/templates/core/feeds/feed_list.html` and `feed_list_results.html`).

One card per thing: icon, name linked to its Object page, a muted label, status chip, a short line of facts, one
action button and the ⋯ menu; under it, if the listing has one, a body (the Feeds listing's strip of recent outcomes,
`_history_strip.html`, is its own). Filter chips with counts, a search, a sort; paginated. A card is a summary, not a
panel: no header strip (see "Panel vs. card" in `template_conventions.md`).

To build one:

- **View**: mix `CardListingMixin` (`core/views/cards.py`) into Wagtail's `BaseListingView`, or a snippet's
  `IndexView`. Set `chip_groups` (`ChipGroup`s; each counts over the rows the groups before it leave), `sort_options`
  (`SortOption`s, the first the default), `noun_plural`, `add_label` and `get_add_url()`. Implement `get_rows()` —
  every row, built in Python, for tens to a few hundred — and `decorate_page(rows)` for what costs a query per row:
  it runs on the page's rows only, in a fixed number of queries.
- **Rows**: subclass `CardRow` (`name`, `detail_url`, `icon`, `status`, `label`, `is_inactive`, `classname`,
  `search_texts`). `status` is any state with `label`, `color` (critical, warning, positive, info, grey), `icon` and
  `rank`; it is drawn by `core/status/_chip.html` (`core/css/status.css`), which the Object page's header uses too.
- **Template**: the results fragment extends `core/cards/listing_results.html` and fills `card_status`, `card_facts`,
  `card_actions` and `card_body`, each with `row`. The page shell links `core/css/cards.css`, `core/css/status.css`
  and `core/js/cards.js`; a listing's own styling (a kind's colour) goes in its own stylesheet, through `classname`.

## Tree

Things nested inside each other — Catalog → Collection → Variable. Reference: the Catalogs index
(`core/views/catalog_tree.py`) and the Download access page; shared look and behaviour in
`core/static/core/css/tree.css`, `core/static/core/js/tree.js`, `core/templates/core/tree/`.

Rendered whole by the server; branches start closed; a filter box replaces pagination; the address names the row it
opens at (`?node=catalog:12`). The tree only looks: every row leads out — to an Object page, Settings tabs or a menu
action. What a page does with a row is its own; how a row looks and opens is shared (ADR 0059 §2).

## Settings tabs

Changing one thing, **one concern per tab**, each tab with its own address, form and Save. Reference: a Collection's
Settings (ADR 0059) — `core/views/settings_tabs.py` (`SettingsTab`, `SettingsArea`), `collection_settings.py` and
its siblings, `core/templates/core/settings/`, `core/static/core/css/settings_tabs.css`.

There is no add or edit form for a catalog object: looking happens on its page, changing on a tab, creating in a
Wizard. A tab shows only to a user who may use it. On an Object page the Settings tab is this layout inside the shell.

**On a feed's page** (ADR 0061), Settings is a strip of steps (`gr-settings-steps`) under the feed's tabs, declared in
`core/views/feed_settings.py`'s `steps()`. A step's page extends `core/feeds/settings/base.html` with
`settings_context()`. A step over many objects lists them, and each opens a sub-page with the object's own Settings
tabs, served under the feed by `FeedFrame` through `SettingsArea.serve_tab` — the same tab as on the object's own
page, never a copy — and the tabs only a feed has beside them (`FeedTab`). A user who may not change the object reads
its tabs with the fields disabled. A fixed answer is shown on its step with why (`gr-settings-fixed`).

## Wizard

Creating something step by step, where each step's choices depend on the last. References: the Harvest Feed Wizard
(`harvest/wizard_views.py`, `harvest/templates/georivaharvest/wizard_*.html`), the pull feed wizard
(`sources/templates/georivasources/wizard_*.html`) and the push feed wizard
(`ingestion/templates/georivaingestion/wizard_*.html`).

Step pills along the top, one step per page with Back and Next, and a last step that saves everything together or
nothing. A wizard creates; it is not used to change something that exists (that is Settings tabs). The three wizards
each carry their own frame CSS today; a new wizard copies the Harvest one's frame (`wizard_base.html`).

A wizard kept in the session is one wizard however many tabs it is open in. In the Harvest one a step's form says what it was opened on
(`includes/wizard_page.html`), and the step refuses one sent after another tab moved on, says so, and shows the wizard
as it now stands; a step that reads something slowly takes up the session again before it saves
(`read_session_again`).

## Conditional fields

A field that does nothing for what another field holds is hidden until it does. On any layout, one helper does it:
`core/conditional_fields.py`, over Wagtail's own `w-rules` controller.

- **Hide only what the code proves unused.** Find the code that reads the field and see that it is ignored for those
  values. A field that is only unusual, or that something else still reads (a command, an API), stays in view.
- **Declare it once.** A form mixes in `ConditionalFieldsMixin` and sets `conditions`, `{field: {other field: values}}`;
  a Settings tab sets `conditions` on its `SettingsTab`; a Wagtail panel uses `ShownWhen`. A tick box is `TICKED` or
  `UNTICKED`. A template draws the field with `{% conditionalfield field %}` inside an element carrying
  `{% watches_conditions %}` (`{% load conditional_tags %}`); a page with no Django form writes `{% shown_when "name"
  "value" %}` itself.
- **Hiding never changes what is saved.** The field is still posted, so switching back finds what it held. What is
  cleared on save is the form's or the model's own rule, said there.
- **A hidden field never stops a save.** The mixin drops the errors of a field that does not apply. Where the browser
  checks the form too, put `novalidate` on it, or `{% enabled_when … %}` on the input when its value need not be kept.
- **A field with an error is in view**, folded sections included.
- **Without JavaScript every field shows.** Never send one hidden to a person who may change it. For a reader the
  fields are disabled and `w-rules` cannot read them, so the server hides what does not apply.
- **A field that can never apply is not on the form at all**: remove it on the server (a forecast collection has no
  chunk period).
- Test each one: what is left in it when it does not apply is saved over by nothing and stops nothing, and an error
  in it when it applies is shown.

A list of choices is shortened by the same rule: leave out only what a save would refuse, and always keep what is
already chosen. Units follow the incoming unit through `core/js/unit_choices.js`.
