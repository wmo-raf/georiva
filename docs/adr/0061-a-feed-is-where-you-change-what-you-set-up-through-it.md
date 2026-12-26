# A feed is where you change what you set up through it

## Status

accepted. Supersedes the alternative ADR 0059 rejected, "the feed's page as the home of every setting"; completes ADR
0060 §3's deferred split of a feed's Settings.

> **Amended (December 2026).** A feed's page has a Collections tab again, only to look: see §2.

## Context

Each kind of feed is created by a wizard (Harvest Feed Wizard, New Push Feed Wizard, the pull Source Setup Wizard).
A wizard asks in the order the task makes sense: where the data comes from, what is in it, what to call it, how
often. Its answers land on several objects — the feed, its Catalog, its Collections and Variables, a harvest's
Variable mapping — and some are set without being asked.

Once the feed existed, changing one of those answers was a hunt. The feed's Settings tab held the feed's own fields;
a Collection's name was on Collection settings, reached from a card's "Settings" button; a Variable's units on
Variable settings, reached from the push Settings tab or the Collection page; a harvest's mapping on a long inline
form; its hosts on "Re-check upstream" in the ⋯ menu; Download access on its own page. The wizard had never shown
where its answers went, so nobody could know where to look. ADR 0059 had chosen ownership as the map — each value is
changed on its owner's tabs — and rejected the feed's page as the home of every setting, because a Collection can be
filled by several feeds or by a recipe.

The people changing a feed think in the feed's terms, not the data model's.

## Decision

### 1. The feed is the way in

Everything a feed's wizard asked, and everything else about the feed's own Catalog, Collections and Variables, can be
changed from the feed's **Settings** tab. Ownership still decides where a value is stored; it no longer decides where
a person goes to change it. A step never says which object an answer is stored on: the person sees one feed.

### 2. Settings is a strip of steps that follow the wizard

A feed's Settings tab is a second strip under the feed's tabs: one **step** per wizard step, with the wizard's words,
in its order, then what the wizard did not ask. Each step has its own address and its own Save (the Settings tabs
layout, ADR 0059 §2, inside the Object page). The kinds' steps are declared in one place,
`core/views/feed_settings.py`:

| Kind    | Steps                                                                                     |
|---------|-------------------------------------------------------------------------------------------|
| Harvest | Upstream, Images and files (or Maps and places), Schedule, Catalog, Collection, Download access |
| Push    | Catalog, Feed, File format, Collections, Download access                                  |
| Pull    | Catalog, Feed, Collections, Download access                                               |

A step that covers many objects — Collections, a harvest's Variables — lists them; each opens a **sub-page** under the
step, inside the feed's page, with that object's own tabs and a Save of its own. A Collection's sub-page has its
Settings tabs (Describe, Publishing, Forecast retention, Area statistics, Timeseries) and Variables; the time resolution
the push wizard asks for is on its Timeseries tab, to set if it was left blank (#1081); a Variable's has
Describe, Units, Time statistic and Styling. A tab the feed owns is put beside them: a pull feed's per-collection
"Source" (the link's config and cadence), a harvest Variable's "Mapping" (not a vector's, ADR 0048). The breadcrumbs
run Feeds → feed → Settings → the object, and a save returns to where it was made.

The Collections tab leaves the feed's tab strip: it is the Collections step. Products stays a tab, because most of
what it holds is acted on (run, toggle, re-bind), not set.

**Amended: a Collections tab, to look at.** With Collections only a step, a feed's page showed the products made from
its data but not the data: what it has filled and how recent that is was found under Settings or in the Catalogs tree.
Every kind of feed now has a **Collections** tab, before Derived products. It holds a card for each collection *the feed
fills*, saying what the Catalogs tree says of it (badges, items and how recent, each Variable's colours, from the tree's
own code) and opening its Collection page. It judges nothing: health stays the feed's. It changes nothing: adding,
removing and setting up stay on the step, which its one "Manage collections" button leads to. The tab has the address
`…/collections/`; the step moved to `…/settings/collections/`. A Harvest feed has the tab too, for its one collection.

A derived product's output is put in the catalog of its first input (ADR 0066 §14), so a push feed's catalog can hold
collections the feed does not fill. They are on neither the tab, nor the step, nor in the count on the feed's card
(`filled_collections`); the product leads to them.

### 3. One form, two places

A Catalog, Collection or Variable tab under a feed is the same `SettingsTab` its own settings page uses
(`SettingsArea.serve_tab` with a frame), so the two cannot drift: the same fields, cleaning, log entry and permission.
A user who may not change Collections sees a Collection's tabs read-only. The feed's own steps, a harvest Variable's
Mapping tab included, ask for `change` on the feed and are read-only without it; adding Collections and Variables
through the feed asks for the same, and removing them, with their data, for `delete` on Collection
(`core/feed_permissions.py`). Download access is a step for organisation
admins only, and sets access through the same `DatasetTree.propose` the Download access page uses, with the same
confirmation before anything becomes Restricted.

The per-object settings pages stay, for objects no feed made and for people who think in catalogs. When a feed made
the object, its page says so and links to the feed's step; it does not redirect.

### 4. Shared objects are edited in place, and say so

A Catalog has one feed (ADR 0034), so it is never shared. A Collection can be read or filled by another feed's derived
products; its sub-page then names them ("Also used by …") above its tabs. Nothing is forked or copied.

### 5. What cannot change is shown, not hidden

A wizard answer that is fixed once the feed exists — a harvest's upstream, collection and shape; a Catalog's slug and
format; a push feed's forecast flag; a pull feed's catalog — is shown read-only on its step, with one plain line saying
why and what to do instead ("To harvest a different collection, create a new feed").

### 6. What this closes

- A harvest feed adds Variables after setup from its upstream ("Add from the catalog", as the wizard calls its upstream), with the wizard's own picker
  over a fresh survey. Each box on the page is numbered by its place in that survey, what the feed reads already keeping
  its number, and one ticked for something mapped since the page was opened is refused with that said (#1077).
- A push feed adds a collection or a file variable after setup from a new sample file. A file variable the feed already
  reads by the time the form is saved (a double click sends it twice) is not added again: nothing is.
- A pull feed's per-collection cadence is editable even when its plugin declares no other field for the link.
- A harvest's cadence is chosen from the wizard's choices on its Schedule step too.
- "Re-check upstream" is on the Upstream step (the ⋯ menu keeps a shortcut).
- Unticking a pull feed's variable asks first: it deletes the Variable and its data.
- The push wizard ends on the new feed's page; the pull wizard counts its four steps.

Not closed: switching a harvest between a rolling and a fixed window (ADR 0042 §14 makes it follow what the survey
finds), `allow_http` (an operator's switch), and a Publishing step in the wizards.

## Consequences

- `.claude/docs/ui_patterns.md`: after a wizard, a thing is changed on its Object page's Settings, laid out as the
  wizard's steps. "A wizard creates; it is not used to change" still holds.
- ADR 0059 §1's list of where a catalog object is changed gains "its feed's Settings"; "Download access is set only
  on the Data access page" becomes "through the Download access page's own proposal", from either place.
- ADR 0060 §3's tab table loses Collections (it is back, only to look: §2, amended).
- A plugin species' extra fields are on its Feed step; a plugin still adds no step of its own.
