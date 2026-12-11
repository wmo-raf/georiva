# An app says which Variables it shows, and where

## Status

accepted. Amends [ADR 0039](0039-plugins-contribute-page-routes-under-a-reserved-prefix.md): a `WebApp` may declare
`links_for`. Uses the portal's Apps list (`pages/home/portal_apps.py`).
Amended by #959: the admin's Collection page shows App links too, hidden apps marked.

## Context

A dataset page shows one Variable at a time: its items, and the **Connect panel**'s endpoints. The same Variable may be
on a map in an **App**. The forecast viewer, for one, binds each of its quantities to a Collection's Variable, or to a
u/v pair for a vector. Nothing led from the dataset page to the app, so a visitor who found the data could not see
it drawn as the app draws it, short of finding the app and the model and the quantity by hand.

Core does not know which Variables an app shows. It knows only what a plugin declares in its `web_app` module: a
slug, an entry document, a name, an icon, a description (ADR 0039). Which Variables the viewer shows is in its
own tables (`ForecastSource`, `QuantityBinding`), and the shape of a link that opens it at one of them is between its
own two halves.

## Decision

1. **The app answers.** A `WebApp` may declare `links_for(request, variables) -> {variable_pk: [AppLink]}`: the
   places the app shows each of `variables` to whoever made `request`, a Variable it does not show left out (it may
   also be told the time on screen, §7). It is
   asked once for a whole page's Variables — the sidebar marks every one — so an app answers in a query or two, not
   a query per Variable. An app that declares none is never offered. Core
   does not guess — not "every app for every Variable", not "an app for its Collections" — and an editor does not
   restate it in a setting, because the app's own records are the one source that cannot drift from what it shows.
2. **The link's shape is the app's.** An `AppLink` is a `label` for people ("Wind"), a `query` and an optional
   `path`. Core joins them to the app's **Mount** — the address the operator chose, which the plugin never sees — and
   never reads them. Both halves of a plugin ship from one repository at one version (ADR 0036), so the query its
   Python half writes and the parameters its bundle reads cannot be deployed apart; keeping them in step is the
   plugin's test, not core's.
3. **What the app shows, and nothing more.** `links_for` filters the way the app's own data does: the viewer asks
   its bindings, on Collections `visible_to(request)`, scoped to the active organisation — the queryset its
   catalogue serves. The button and the app cannot disagree.
4. **The site's list decides which apps are asked.** A dataset page asks the apps its site lists
   (`portal_apps`), in that order, under the titles the site gave them. An app a site hides is offered nowhere.
5. **A link is where the app starts, not a promise.** A link outlives the page it was drawn on: a binding is
   removed, a Collection goes private. An app opened with parameters it cannot honour opens at the nearest view it
   has, and may say what it showed instead (#958): once a link names a run, a silent swap can show a visitor a
   different forecast from the one that was shared. The viewer opens a run it no longer offers as its latest, at
   the same moment, and says so above its time bar.
6. **An app that fails costs itself its links.** `links_for` is asked while a public page renders. If it raises,
   or answers with anything but `AppLink`s for the Variables it was asked about, core logs it and offers no link for
   that app; the page renders.
7. **The time on screen is told, not appended** (#958). `links_for` may take `run` and `time` keywords: the run and
   valid time on screen, aware datetimes or None. Core passes them to an app whose `links_for` takes them and asks
   one that does not as before; it never writes them into a link, so the query stays the app's (§2). A dataset
   page tells the run only when the visitor chose one in its **Forecast run** filter and it is listed: its default
   run is the app's default too, and a link copied from it should not stay on a run a newer one has replaced. An
   item page tells the item's run and valid time. A run the app does not offer — the viewer offers complete runs
   only — opens its usual run, as an unknown model does (§5).

On the dataset page, two things show it:

- **A "View in" strip** in the Connect panel, under its header, one chip per place: the app, and what it shows the
  Variable as — "Forecast Viewer · Precipitation", "Forecast Viewer · Wind" on a u10 page. Several apps are several
  chips, which wrap; none is no strip. Links open in a new tab, so the listing a visitor was reading stays where
  it was.
- **Marks in the sidebar's variable list**: each app's icon beside a Variable it shows, two at most, then "+n". They
  are not links — they sit inside the Variable's radio label — and say which apps in a tooltip and to a screen reader.

The Connect panel's header stays the Connect toggle, the `<summary>` of a `<details>` that holds nothing else. The strip is
the `<details>`' neighbour, so it is in view whether the panel is open or not, and the panel's body is the strip's
neighbour, shown while the `<details>` is open (`:has`) — the panel still works without JS, and no link sits inside
a `<summary>`, where it would be interactive content inside a button.

The item page has a **View in** row of its own, above the map and across it and its Variable panel, opened at the
item's run and valid time. Its map switches variable in place, so every mapped variable's chips are drawn and the
one on the map shown; a variable no app shows has a line saying so, so the row, and the map under it, stay put as
the visitor switches. No app showing any of them is no row. An item card on the dataset page carries no link: the
card is one link already, and a link inside it would be nested.

The admin's **Collection page** (#959) has a **Shown in** column on its Variables table: each place an app shows the
Variable, as "Forecast Viewer · Wind", opening in a new tab. A column, not the header panel, because a link is
about one Variable (as the dataset page's strip is). It asks every app the instance serves, as the operator, so an
operator who has just bound a Variable can check it is offered: the site's titles and order, and an app the site
hides listed too, marked "Hidden on the site" (`variable_app_links(..., include_hidden=True)`). The operator sees
what a member sees: a private Collection's links reach no visitor, which its Visibility fact already says. No app
showing any Variable is no column.

## Consequences

- A plugin opts in by writing a function, and reads its own tables there; core gains no table and no setting.
- The viewer reads `source` and `quantity` from its address once, on load, and `run` and `time` when a link names
  them (§7).
- Every app is asked once per dataset page render, for every Variable in the sidebar; the viewer answers in two
  queries.
- An app whose bundle cannot yet take parameters should not declare `links_for`: a link that opens the app's
  default view looks broken.

## Out of scope

- An app writing its state back to its address, so that any view can be shared.
- A plugin that is not an app (a Publication) saying where it publishes a Variable.

## Alternatives considered

- **A Wagtail hook any plugin may register.** It would let a non-app answer, but the button means "open this app",
  and only a `WebApp` has an address core can build on. A hook would have to return whole URLs, and so learn the
  operator's mount.
- **An editor ticks "show in app" on a Variable.** It restates the app's bindings, and drifts the moment one is
  removed.
- **Links nested in the `<summary>`.** No layout change, but nested interactive content.
- **A button beside Connect, a menu for several.** Tried first: it crowded the header with two actions of one
  weight, and hid which quantity the app would open on behind the app's name.
- **A tile in the page header, for the whole Collection.** Seen first, but about the Collection, not the Variable on
  screen, so where it opens was a guess.
