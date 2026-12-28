# What a plugin may rely on

Core and its plugins are released separately. This page says which parts of core a plugin can build on, so that a change
elsewhere in core does not break it. Why it exists, and how it is checked:
[ADR 0069](../adr/0069-known-plugins-are-tested-against-core-and-do-not-block-it.md).

## Supported

Core changes these deliberately: the pull request says so, and the known plugins are updated to follow.

| What | Where | Guide |
|------|-------|-------|
| Data source and feed base classes, fetch strategies, collection definitions | `georiva.sources` (`source`, `models`, `fetch`, `collection_definitions`) | [Writing a source plugin](writing-a-source-plugin.md) |
| Product templates and processes | `georiva.processing.workflows` (`templates`, `processes`), `georiva.geoprocessing` | [Derived products](derived-products.md) |
| Which Shapes (areas) are made from a collection | `shapes_made_from` in `georiva.processing.products` | [ADR 0067](../adr/0067-shapes-are-shown-on-the-dataset-pages.md) |
| Format plugins | `georiva.formats` | [Format plugins](../format-plugins.md) |
| Domain events, Domain signals, task base classes and the Celery app | `georiva.events`, `georiva.ingestion.domain_signals`, `georiva.config.celery` | [Domain events](domain-events.md) |
| Routes and pages: the `api_urls` and `web_app` modules | `georiva.core.web_apps` | [Installation](installation.md) |
| Builds and publishing objects | `georiva.core.build_discipline`, `georiva.core.publishing` | [ADR 0027](../adr/0027-shared-build-discipline-without-a-writer-abstraction.md) |
| Storage: buckets and keys | `georiva.core.storage` | [Storage](storage.md) |
| Reading values and units | `georiva.core.values`, `georiva.core.unit_utils` | [ADR 0046](../adr/0046-values-are-stored-as-produced-and-converted-when-read.md) |
| Tenancy: scoping rows and views | `georiva.organisations` (`ownership`, `access`, `scoping`) | [ADR 0011](../adr/0011-row-level-tenancy-choke-point.md) |
| Admin menu hooks and tile addresses | `georiva.core.menus`, `georiva.core.machine_plane.addresses` | |
| Admin building blocks: card listings, badges, links to a Settings tab | `georiva.core.views` (`cards`, `badges`, `catalog_settings`, `collection_settings`, `variable_settings`) | |
| Models, read through the ORM | `georiva.core.models`, `RunIngestion`, `RunIngestionClosed` and `FileIngestion` in `georiva.ingestion.models`, `DerivedProduct` in `georiva.processing.models` | [Data model](../georiva-data-model-guide.md) |
| Test helpers | the `testing` modules, such as `georiva.organisations.testing`, `georiva.harvest.testing` and, for product templates, `georiva.processing.testing` | |
| The public HTTP APIs | `/api/…` | |
| A texture's `v=`, for a page that writes its own texture addresses: `{render token}-{data version}`, u's and v's joined by a dot | render tokens from `render_config_token`, data versions from `/api/runs/…?variable=` | [ADR 0021](../adr/0021-on-demand-encoded-textures.md) |

## Not promised

These change without notice:

- **Core's admin URL names.** Link with a helper where core has one, such as `collection_settings.tab_url(...)`, and
  cover any other link with a test that renders the page.
- **Anything internal to a pipeline**: the asset writer, the extractor, the Loader's methods. In a test, do not fake one
  of these with a return value of your own; let it run (the test runner keeps storage on local disk) or fake at a
  supported seam, such as the fetch strategy.
- **Core's own tests** (any `tests` package). A helper worth sharing belongs in a `testing` module.
- **Any name starting with an underscore**, and core's templates and CSS classes where a building block above does not
  render them for you.

If a plugin needs something that is not listed, open an issue to have it supported rather than importing it quietly.

## How it is checked

The Plugins workflow (`.github/workflows/plugins.yml`) runs each known plugin's tests against every core pull request that
changes more than documentation, and on every push to `main`. It does not block a merge. To add a plugin, add its repository to the matrix there.

When a job is red on your pull request:

1. Look at the latest Plugins run on `main`. If the same job is red there, your change did not cause it.
2. If you did not mean to change what the plugin relies on, fix it in core.
3. If you did, say so in the pull request, and open the plugin's own pull request before you merge.

To reproduce it, with the plugin cloned into `dev-plugins/` and the dev stack up:

```bash
just test georiva_source_chirps
just test georiva.core.tests.test_plugin_core_imports   # names plugins import from core that are gone
```
