# Catalog objects are created by a wizard and changed one settings tab at a time

## Status

accepted

> **Amended by ADR 0061.** A catalog object a feed set up is also changed from the feed's Settings, through these same
> tabs; the rejected alternative "the feed's page as the home of every setting" is taken up there, with shared objects
> edited in place and saying so. Download access is set through `DatasetTree.propose`, from either place.

> **Amended for derived products.** The product wizard's Outputs step also creates a Catalog, for the product to write
> to: a name, and the boundary it is clipped to. A harvested Catalog's files stay upstream, so it has no Clipping tab,
> and a product of one had nowhere to be clipped. It is not a Catalog nothing fills: it is deleted with the draft it was
> made for, unless something has been put in it.

## Context

A data manager could reach a Catalog, Collection or Variable from many places in the admin, and the places disagreed
about how (#920).

- The three Add Data wizards create them, guided.
- The Catalogs index offered Wagtail's default add and edit forms for a Catalog and a Collection. The Collection form
  held about twenty fields, a row of twelve fields per Variable, a slug tab and an access tab, all saved together.
- The push feed page edited a Variable's name, unit and range, and a Collection's "keep past forecasts", so the same
  value could be changed in two places.
- Item and Asset rows, which only the pipeline should write, had default add and edit forms too.

The default forms were unsafe. They let someone create a Catalog or Collection that no feed would ever fill. They let
someone change a field the pipeline depends on (a slug, the file format, the CRS, a Variable's transform or sources)
after data had arrived, which breaks storage paths or extraction with no warning. A change with consequences, such as
switching a Collection's timeseries route, had nowhere to explain itself.

## Decision

Catalog objects are created by a wizard and changed one settings tab at a time. No default add or edit form remains
for them.

### 1. The rule

- A Catalog or Collection is created only by the DataFeed setup wizard, the New Push Feed Wizard, the Harvest Feed
  Wizard, or a recipe in code. A Variable is created by a wizard, a recipe, or its feed's page.
- A Catalog, Collection or Variable is changed only through a **Settings tab**, the styling surface,
  correct-source-unit (ADR 0046 §8), the Data access page (ADR 0057), or its feed's page for what the feed owns.
- There is no escape hatch in the admin, for the instance admin included. The Django shell is the raw route.
- Each value has one owner: the feed owns what arrives; the Collection side owns how it is named, measured and shown.

### 2. Looking comes before changing

The Catalogs index is one tree of Catalog → Collection → Variable (amended by #933; it was an accordion of Catalogs
holding tables of Collections). It changes nothing itself: every row leads out.

- A **Catalog** row opens and closes. It shows the slug, the file format and how many Collections it holds, and its
  "⋯" menu holds Settings and Delete. A Catalog has no page of its own.
- A **Collection** row's name opens its **Collection page**: one scrolling page of read-only panels (details,
  variables, timeseries store, items, history), the same page whatever fills the Collection. It is not tabbed. It
  carries one "Settings" button, shown only to a user who may use it. The row shows "inactive", the visibility and
  "forecast", and its "⋯" menu holds Settings and Delete.
- A **Variable** row's name opens its Settings for a user who may change collections, and is plain text otherwise.
  It shows the served unit and "inactive". It has no menu: a Variable is switched off, never deleted.

The organisation's whole tree is rendered by the server in one request. Every branch starts closed; a row the address names is open, with everything above it.
A filter box over the tree replaces pagination and the header search: it matches name and slug at all three levels,
shows a match with the rows above it and keeps everything beneath a matching Catalog or Collection. What is switched
off stays in the tree, dimmed. Download access is not shown: it is read and set on the Data access page (ADR 0057
§9). The page header carries one "Add data" button, leading to the Add Data Front Door.

Nothing about the tree is stored between visits. The address names the row the index opens at
(`?node=catalog:12`, as the Data access page's does), with everything above it open: a Catalog settings save, a
Catalog delete that is not confirmed and a Collection delete return to the index at that Catalog.

The tree is the one on the Data access page. Its look (rows, guide lines, kind icons, badges) and its behaviour
(open and close, keyboard navigation, the filter box) are one shared piece that both pages use; what a page does
with a row is its own. Data access ticks rows, acts on several at once, shows a detail pane, loads a branch when it
is first opened and asks the server for its matches; the Catalogs index does none of that.

### 3. Settings tabs

A Settings tab is a page of its own: one concern, one short form in the data manager's language, one Save, one
address. The tabs of one object are joined by a tab strip, which is navigation only.

| Object     | Tab                | Fields                                                                      |
|------------|--------------------|-----------------------------------------------------------------------------|
| Catalog    | Describe           | name, description, provider, provider URL, licence, topics, active          |
| Catalog    | Clipping           | boundary, clip mode                                                         |
| Catalog    | Source files       | archive source files                                                        |
| Collection | Describe           | name, description, sort order                                               |
| Collection | Publishing         | active, visibility                                                          |
| Collection | Forecast retention | forecast horizon hours, retain past forecasts, retain latest run only       |
| Collection | Area statistics    | when area statistics are computed, boundary stats levels, the area map of each variable |
| Collection | Timeseries         | timeseries route; time resolution, while it is blank (#1081); tile height, tile width and chunk period under "advanced" |
| Variable   | Describe           | name, description, active, in timeseries store                              |
| Variable   | Units              | unit, water                                                                 |
| Variable   | Time statistic     | time statistic, statistic window                                            |
| Variable   | Styling            | the existing styling pages, unchanged                                       |

- A tab accepts only its own fields. A posted value for any other field is ignored.
- A tab validates through the model's own cleaning, so a rule such as the timeseries chunk warnings stays where it is.
- A tab that does not apply to an object is absent from the strip and its address is "not found". Forecast retention
  applies only to a forecast Collection; Clipping and Source files do not apply to a Catalog whose assets stay
  upstream.
- Saving returns to where the tab was launched from, with a message saying what was saved.
- A tab writes only its own columns, so a save cannot put back a value the pipeline changed meanwhile (a
  Collection's time extent).

### 4. Fields with no form

Shown on the Collection page or the Catalogs index, never editable:

- Catalog: slug, file format.
- Collection: slug, catalog, CRS, bounds, time resolution once it is set, is forecast. *Since #1081* a blank time
  resolution can be set, once, on the Timeseries tab: nothing was stored by it yet, and without one a Collection that
  is no forecast can keep no Timeseries store (ADR 0058 §5). A push feed wizard, or Add from a sample, that names the
  Collection by its slug and was given a time resolution fills a blank one too. Whichever comes first is kept: each sets
  it only while it is still blank.
- Variable: slug, transform type, sources, and source unit (the last through correct-source-unit only).

A real need to change one becomes its own guarded task, as correct-source-unit did.

### 5. Permissions and tenancy

A Catalog's tabs require the change-catalog permission. A Collection's and a Variable's tabs require the
change-collection permission, so no new permission has to be granted. The same answer gates the address and decides
whether a link to it is shown. Every tab resolves its object through the tenancy dispatcher (ADR 0011), so another
organisation's object is "not found".

### 6. A save is audited in Wagtail's admin log, and History reads it

Every save from a tab writes an admin log entry against the object, of the kind the default edit view wrote
(`wagtail.edit`), naming the tab and the fields that changed. The Collection page's History panel (ADR 0030) shows
these entries beside the Collection's Domain events, with who made each.

A save is not also recorded as a Domain event. Wagtail's log already holds who saved what and when, is already
tenant-scoped through its subject, and a second record of the same fact could only disagree with the first.

### 7. Closing the default views

The add and edit views are removed for Catalog, Collection, Variable, Item and Asset. Their addresses do not resolve
and no redirect is left. Catalog keeps its index and delete; Collection keeps its delete; Item and Asset keep their
listings, and Item keeps the delete of ADR 0053. Choosers are unaffected. A guard test asks the URL resolver, not the
source, so a viewset re-registered by a plugin fails it too.

### 8. In code

`core/views/settings_tabs.py` holds the mechanism: a `SettingsTab` declares its slug, label and fields; a
`SettingsArea` declares one kind of object's tabs, its permission, how an address names the object and where a save
returns to. `core/templates/core/settings/_tab_strip.html` is the strip. Delivery is in four pieces, the closing of
the default views last, so nothing becomes uneditable in between.

The shared tree is `core/static/core/css/tree.css`, `core/static/core/js/tree.js` and the partials in
`core/templates/core/tree/`. `core/views/catalog_tree.py` builds the Catalogs index's rows, each offering only what
its reader may use; `downloads/static/downloads/data_access_datasets.js` keeps what is Data access's own.

## Consequences

- A Catalog or Collection that no feed fills can no longer be made in the admin.
- A value the pipeline depends on cannot be changed after data has arrived, short of the shell.
- A change with consequences has a page of its own on which to explain itself.
- A new field on one of these models is not editable until someone decides which tab it belongs on, or that it has
  no form. That is deliberate.
- The access tab that was attached to the Catalog and Collection default forms goes with them. The Data access page
  is the only place download access is set.
- A Variable can no longer be added, or made a vector over two others, from the Collection side: the Variable rows
  of the Collection form went with it. A feed's wizard or page adds a Variable; the Harvest Feed Wizard declares a
  store collection's vector (ADR 0048 §4). A source unit is changed through correct-source-unit only, whether or not
  the Variable has data yet.
- The push feed page stops editing an existing Variable's name, unit, water flag and value range, and "keep past
  forecasts"; it keeps adding a Variable and what maps a file to one.
- The History panel now reads two kinds of record, Domain events and admin log entries. It pages across both by
  time.

## Alternatives considered

- **Keep the default forms and make the dangerous fields read-only.** Still one long form with one Save, where an
  error in one concern blocks a change to another, and still a default add form that creates what no feed fills.
- **One tabbed form (Wagtail's tabbed interface).** It looks like tabs but is one form with one Save: a tab cannot
  have its own address, its own validation or its own consequences, and an error on a hidden tab blocks the visible
  one.
- **Re-run the wizard to edit.** A wizard is a path through a creation; most of its steps cannot be changed
  afterwards, so an edit would walk through pages of disabled fields to reach one value.
- **The feed's page as the home of every setting.** A Collection can be filled by several feeds, or by a recipe and
  no feed at all. How a Collection is named, measured and shown belongs to the Collection.
- **An instance-admin escape hatch to the default forms.** The forms are unsafe for whoever uses them, and a route
  only one person can take is a route nobody tests. The shell already is that route.
