# A STAC Collection id is `{catalog}/{collection}/{variable}`

> Amends [ADR-0012](0012-self-contained-per-org-api-roots.md) ("ids stay bare") for STAC, as
> [ADR-0045](0045-an-edr-collection-id-is-catalog-dot-collection.md) did for EDR. The organisation is still in the
> hostname and never in an id.

## Status

accepted — see wmo-raf/georiva#1082 (bugs 18, 19, 20 and 24).

## Context

A STAC Collection is one Variable. Its id was `{collection}/{variable}`, and a collection slug is unique only within its
catalog. One organisation with two feeds of one plugin, in two catalogs, published two Collections with the id
`forecast/t2m`. A client that keys by id merged them, and a search by that id returned the items of both with nothing to
tell them apart. ADR-0045 fixed the same defect in EDR and took STAC to be safe because its addresses name the catalog;
its ids did not. Nor could the id be used as an address: `/collections/{id}/` was a 404.

A search had a second fault. It returned each Item once, but an Item is in the Collection of every Variable it holds.
Unless a search named exactly one Variable, its results said they were in a Collection that does not exist.

## Decision

1. **A Variable's STAC Collection id is `{catalog}/{collection}/{variable}`**: the Collection's `id`, an Item's
   `collection`, and the ids a catalog's queryables list. It is also the path the Collection is served at.
   `stac_collection_id` in `stac/ids.py` spells it. A catalog's own id is still its slug.

2. **A search reads the ids it gave before.** An id is read as the first of these that names something the caller may
   see: `{catalog}/{collection}/{variable}`; `{collection}/{variable}`, the id until now; `{catalog}/{variable}`, older
   still; `{catalog}`; `{variable}`. A catalog's id names all its Variables. It comes before a Variable's slug because
   `/collections/` lists it, and it is read so even when the catalog has nothing to show this caller.

3. **A search returns a Feature for each Collection an Item is in**: one for every Variable searched that the Item holds
   an asset for, each with that Variable's assets, title and links. With no `collections`, every active Variable the
   caller may see is searched. `limit`, `numberMatched` and `numberReturned` count Features.

4. **An Item is in a Variable's Collection only if it holds an asset for it.** A run's total has no step 0, so that step
   is not in its item list, its search results, their counts, or the Collection's temporal extent.

5. **EDR links to these Collections as `related`.** An EDR collection is a GeoRiva Collection, with all its Variables. Its
   `canonical` link named a STAC Collection for the whole of it, which does not exist. `canonical` is for the preferred
   address of the same resource, or of one that contains it (RFC 6596). A Variable's Collection is a part of it, and the
   catalog's only lists the parts, so neither is that. The document has one `related` link for each active Variable.

## Considered Options

- **Keep the id, make collection slugs unique in an organisation.** Rejected in ADR-0010 and ADR-0045: it would stop one
  plugin running two catalogs of the same collection.
- **`{catalog}.{collection}.{variable}`, as in EDR.** Rejected: an EDR id has to be one path segment. STAC's addresses
  already spell the three parts with slashes, search already read that form, and the Connect panel already showed it.
- **A search result per Item, under one of its Variables.** Rejected: which one would be arbitrary, and a client asking for
  two Variables would get the assets of one.

## Consequences

- **Every client sees the new ids.** One that stored `{collection}/{variable}` can still search by it, but the results
  say the three-part id, so code that compares ids, or looks a stored one up in a list of Collections, has to be updated.
  Where two catalogs share a collection slug, a search by the old id still finds both. The results now say which is which.
- **A search that does not name one Variable returns more Features than before**, and an Item's `id` can occur several
  times in a page. A Feature is identified by its `collection` and `id` together, as STAC has it.
- **A search by a bare word that is both a catalog and a Variable now finds the catalog's items.** Before, it found the
  Variable's.
- A search of everything has to look at every pair of an Item and a Variable to count them, so its cost grows with the
  number of assets, not of Items. One that names a Variable reads that Variable's assets only.
