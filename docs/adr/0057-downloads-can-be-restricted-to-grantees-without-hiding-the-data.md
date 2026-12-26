# Downloads can be restricted to grantees without hiding the data

> Amends [ADR 0014](0014-private-tier-and-per-user-api-keys.md) (who a `private` collection is served to) and
> closes, for restricted data, the side door [ADR 0015](0015-nginx-auth-request-gateway-for-tiles.md) left open
> (the anonymously readable `georiva-assets` bucket).

## Status

accepted

## Context

An institution often wants a dataset that anyone can find, browse and look at on a map, but whose files only
named partners may take away. Examples are a reanalysis licensed to one university, or radar shared with a
humanitarian agency under an agreement. GeoRiva had no way to say this:

- The only control was the **Visibility tier**, which decides who may *see* a collection at all. A `private`
  collection is invisible to outsiders, so a partner cannot be shown it without also showing it to everyone.
- A local asset's STAC `href` and every download button pointed at an unsigned URL on the `georiva-assets`
  bucket, which MinIO serves to anyone. Hiding a button would have protected nothing.
- People outside an Organisation could not get in at all. Accounts are created only as members, a membership
  means the person belongs to that institution and sees all of its `private` collections, the only sign-in was
  the Wagtail admin's, and API keys could be minted only inside the admin.
- Titiler's stock factory served native-resolution GeoTIFF crops (`/bbox`, `/feature`) and `.tif`/`.npy` tiles
  and previews. Nothing in GeoRiva called them, but anyone could.

## Decision

1. **Download access is its own setting, separate from visibility.** It is `open` or `restricted`, and can be
   set on a catalog, a collection or a variable. A level that sets nothing inherits from the level above. The
   most specific setting wins in both directions, so an `open` variable can sit in a `restricted` collection and
   the reverse. `open` behaves exactly as GeoRiva did before. Restriction does not flow through derivation: a
   derived variable takes its setting from where it sits, not from its inputs. A vector variable's files are its
   u and v, so a holder needs both. It fails closed: a vector variable is restricted when it or either of its u
   and v is, even if its own setting is `open`, and the bucket policy denies its prefix too.

2. **Who may download restricted files.** Members of the owning Organisation always may. Anyone else needs a
   **Download grant**. A grant:
   - goes to one user or to an **Access group**;
   - names a catalog, collection or variable, and covers everything restricted beneath it, including what is
     added later;
   - can carry an end date and a valid-time window, both optional.

   Only org admins and the instance admin create, change or revoke grants. Members can see them.

   _An end date is a day in the time zone of the admin who typed it, stored as the first instant after it. Pages show that
   day, or the exact time with its zone when the reader's own day ends at another moment. A window is of data, so its days
   are UTC days ([#1083](https://github.com/wmo-raf/georiva/issues/1083))._

3. **A grant also confers visibility.** Holding a grant on anything in a `private` collection lets the holder
   see that collection, on every plane `visible_to()` serves, the Tile gateway included. It does not let them
   see the Organisation's other `private` collections or open its admin. This amends ADR 0014: `private` now
   means members *and* grant holders. Without it, a grant on unpublished data, the likeliest case, would be
   useless.

4. **Outsiders are Data users, not members.** A data user is an account with no membership. An org admin
   creates one, or finds an existing one by exact email; there is no browsing or searching another
   Organisation's people. There is one account per person across the instance, so grants from two Organisations
   land on the same account. Data users sign in at a new `/account/` area, outside the admin, where they see
   their grants and mint and revoke their own API keys. An admin of the organisation that created the account
   resets their password, because there is no outgoing email (#257). No other organisation may, even one that
   grants to them: setting a password it knows would let it sign in as them and take what others granted. The
   account is how they prove identity: a browser session or one of their own `grv_` keys, never a shareable
   token, so every download is traceable to a person and revoking one person cuts off no-one else.

   _One account per person holds in every form that makes an account or changes its email
   ([#1083](https://github.com/wmo-raf/georiva/issues/1083)): an email another account has, whatever its case, is
   refused by Add member, Wagtail's Users and Account pages and Django's admin. All of them run `User.clean`, which
   `accounts/emails.py` wraps at startup (`refuse_taken_emails`). It is not a rule of the database, which has no
   unique constraint on the email: `createsuperuser`, code that saves without `clean`, and two accounts created at the
   same moment can still make a duplicate. Two active accounts with one email can be granted to by nobody. An org
   admin adds a member as they add a data user, by exact email first: an existing account joins with the chosen role,
   and otherwise one is created. That page says of an account only whether the address has one, and only org admins
   can ask. The Account page, which every member reaches, refuses without giving the reason. An email whose only
   account is deactivated, or that several share, is refused by Add member and the Download access page alike, which
   say to ask the instance admin and not which of the two it is._

   _So an organisation can make another organisation's data user its member, by their email alone. From then on the
   organisation that created the account can no longer set its password or revoke its API keys: someone who belongs to
   an organisation is looked after by that organisation's admins (`downloads/granting.py`). What it granted them it can still
   revoke ([#1083](https://github.com/wmo-raf/georiva/issues/1083))._

   _A data user who becomes a member keeps their grants and groups, which apply again if the membership ends. Their page
   still opens from a group or a grant, though the Data users tab no longer lists them, so an admin can see these and
   take them away. The page that ends a membership lists what will apply again. A member is not added to a group ([#1083](https://github.com/wmo-raf/georiva/issues/1083))._

5. **The gate is a redirect, not a stream.** A restricted asset's `href`, and every download button for it,
   point at a GeoRiva download URL. That is a DRF view, so it accepts a session or an API key. It decides
   access, writes one **download log** row (user, key, asset, time) and redirects to a short-lived presigned
   MinIO URL. MinIO still moves the bytes, so a 2 GB GRIB file never ties up a Django worker, and a leaked link
   goes stale within minutes. Restricted assets carry the STAC Authentication extension (`auth:schemes`), so STAC
   Browser and pystac know to send credentials. `open` assets keep their direct URLs.

   _STAC Browser supports neither scheme and cannot tell that its visitor is signed in, so our build of it
   (`deploy/stac-browser/config.custom.mjs`) drops an asset's `auth:refs` and links straight to the gate, with a note
   that the file is restricted in place of the lock ([#999](https://github.com/wmo-raf/georiva/issues/999)). The STAC
   API still publishes both schemes, for every other client. Its map still reads a restricted COG through the gate, as it did before: a visitor without
   access gets no layer._

   _GDAL sends `Authorization` on to MinIO after the redirect, and MinIO answers 400 because the link is already
   signed, so a Bearer key opens nothing in QGIS or rasterio. The gate also takes the key as `X-API-Key`, which
   MinIO ignores, and as `?api_key=`, which stays on the gate's URL
   ([#1005](https://github.com/wmo-raf/georiva/issues/1005)). A restricted asset's `auth:refs` names `X-API-Key`
   first, then Bearer, then the session cookie. A tool told to send the header sends it to every address it opens
   with that setting, so a harvested file's upstream host receives it too; the dataset page says to send a key only
   to this site._

   _One download log row now stands for a caller's requests for a file within an hour of the first, with how many there
   were and when the last came, because a map or GDAL asks several times to read one file
   ([#1006](https://github.com/wmo-raf/georiva/issues/1006)). A caller is an API key, a person's browsers, or everyone
   anonymous together. A second download within the hour shows only in the count. `HEAD` is logged as `GET` is: GDAL can
   read a file having sent the gate nothing else._

   _A row whose account or key was deleted says so, rather than reading as an anonymous browser. A row from before callers
   were recorded, with neither left, says it could be either ([#1083](https://github.com/wmo-raf/georiva/issues/1083))._

6. **Files stay where they are; the bucket policy changes.** The `georiva-assets` anonymous-read policy denies
   the key prefix of every restricted collection and variable (`{org}/{catalog}/{collection}/` and
   `…/{variable}/`). Switching a node's setting is a policy rewrite: instant, no copying, and Titiler's storage
   paths unchanged. This is why a variable is the finest level that can be restricted. A single file has no
   prefix of its own, and ingestion creates thousands of them a month, more than a bucket policy can list one
   by one. The valid-time window narrows who passes the gate; it never touches the policy.

   _The policy also denies the prefix of every collection that is not `public`, whatever its Download access
   ([#1038](https://github.com/wmo-raf/georiva/issues/1038)). Before, a `private` collection under an Open catalog
   (a derived product's output, made "private until you share it") had files anyone could read from the bucket at a
   guessable key. Its files now go through the gate like a restricted collection's. The gate checks visibility
   first, then lets members and the holders of a grant reaching it take an Open file. Making a collection
   `private` or `internal` rewrites the policy, and counts against its size as restricting it would. A change of
   visibility that would push the policy past its ceiling is refused on the Visibility field. Deleting a catalog, collection or variable rewrites the policy once its transaction commits, so a deleted prefix frees its place and never denies a `public` collection made later under the same slug.
   `downloads.access.collection_is_denied` is the rule._

   _An inactive collection is denied as well, and so is every collection of an inactive catalog, whatever their
   visibility and Download access: withdrawing a collection by unticking Active withdraws its files. The gate answers 404
   for them, to members too, as every other plane does; making the collection or catalog active again restores what
   its visibility and Download access say. An inactive catalog takes one prefix (`{org}/{catalog}/`) however many
   collections it holds, to spare the policy's size limit. Making a catalog active again can therefore grow the
   policy; a change either way that would push it past its ceiling is refused on the Active field. This
   decision covers collections and catalogs: an inactive *variable* in an active collection is not denied._

   _Several nodes set at once are one change of the policy: it is measured once, for how it would end, and rewritten
   once. Measured one node at a time, opening a Restricted collection and the Restricted variables in it could be
   refused for a state in between ([#1083](https://github.com/wmo-raf/georiva/issues/1083))._

   _The policy is one document for the whole instance, so its writers (a change's rewrite, container start) take
   turns: each holds one database lock from reading the settings until its put has ended, so the newest settings are the
   ones in place._

   _The policy follows the settings even when storage or the queue is down as a change commits: a periodic task on
   `georiva-default` puts it again every five minutes, whether or not anything changed, which also restores a policy
   altered in storage itself. What was last applied, and since when it has been failing, is one row
   (`AssetsPolicyState`); until a first put has succeeded, what is denied is read from the policy storage holds, and
   nothing counts as denied when that cannot be read. When a rewrite runs out of retries, or the periodic task fails, each organisation with a
   restriction not applied yet gets one `AssetsPolicyNotApplied` event per spell on its Failures page; with none, the event is the
   instance's. Until the policy in storage says what the settings say, the Download access page names the prefixes
   that are "Not yet applied in storage", in both directions._

   _A derived product's unit puts the policy itself before writing its first file, when the policy in storage does
   not cover the output, and writes nothing if it cannot: its output collection is made `private` as the product goes
   live, and is denied from its first file on. A feed's collection is set up before its first fetch, so a feed relies on
   the rewrite its setup queued and on the periodic task._

7. **When someone is refused.**
   - The download button is always shown, with a lock. (STAC Browser shows a note instead: point 5.)
   - A browser that is not signed in is sent to `/account/` sign-in and back to the download.
   - A signed-in browser without a grant gets a 403 naming the owner's contact.
   - An API client gets a JSON 401 (no key or a bad key) or 403 (a valid key with no grant).

8. **Titiler's export routes are switched off for everyone.** `/bbox` and `/feature` are removed, and `/preview`
   and tiles serve image formats only. Nothing in GeoRiva used them, and leaving them on would have let one
   `/bbox/…tif` request bypass the gate. No per-collection logic is added to the Tile gateway.

9. **One central admin page.** A **Data access** menu item opens one page with five tabs:
   - **Datasets**: a lazily loaded catalog → collection → variable tree with search and a "restricted only"
     filter. It shows each node's own and effective setting, and the grants that reach it with where each one
     comes from. Several nodes can be selected at once to change their setting or grant access to all of them.
   - **Data users**.
   - **Access groups**.
   - **All grants**.
   - **Download log**.

   _A vector whose u or v is Restricted is shown Restricted wherever a node's access is shown to be changed (the tree,
   its "restricted only" filter, the detail pane, a feed's Download access step), naming the u or v that restricts it,
   and the pane says that whoever takes its files needs access to those too. The confirmation gives a vector restricted
   this way a row of its own when nothing selected holds it. It also names the grants that reach a vector but not the u or v
   becoming Restricted, which stop being enough, even for a vector that was Restricted already
   ([#1083](https://github.com/wmo-raf/georiva/issues/1083))._

   Before anything is restricted, a confirmation lists what it affects: file counts, direct links that will stop
   working, and grants already in place. Catalog and Collection edit pages get an **Access** tab that summarises
   access and links to the node on the central page. Members see everything read-only.

   _The Access tab went with those edit pages
   ([ADR-0059](0059-catalog-objects-are-created-by-a-wizard-and-changed-one-settings-tab-at-a-time.md)): the
   Collection page says the effective setting and links to the node on the central page, which is the only place
   it is set._

   _The page was renamed **Download access** and moved into the Data menu, after Push feeds
   ([#935](https://github.com/wmo-raf/georiva/issues/935)); its addresses under `/admin/data-access/` did not change._

## Consequences

- **The gate protects files, not values.** Map tiles, the encoded textures the viewer decodes in the browser
  (ADR 0021), point queries, EDR and analysis still follow visibility alone. Anyone who can *see* a restricted
  collection can extract values from it, but not take its files. An institution whose values themselves must
  stay closed keeps the collection `private` and grants visibility (point 3).
- **Remote assets are not gated.** A harvested Remote asset keeps its upstream `href` (ADR 0042, 0043).
  GeoRiva never serves its bytes, so restricting the link here would protect nothing. Once materialized, it is
  an ordinary local asset and the gate applies.
- **Restricting something breaks the direct links already in circulation** for anyone without access. That is
  the intent, and it is why the confirmation step exists.
- **Bucket policy size limits how many restricted prefixes the policy can hold.** An instance with very many
  restricted variables may need to restrict whole collections instead. Measured on MinIO (silo
  RELEASE.2026-09-16): the largest policy accepted is 20,480 bytes (20 KiB, the same as AWS S3); one byte more is
  refused with `PolicyTooLarge`. Written compactly, each prefix costs its own length plus about 20 bytes, so the
  policy holds about 230 restricted, non-public or inactive collections with typical slugs, or about 170 variables with long ones,
  across all organisations together. A change that would push it past that is refused, and never half-applied.
- **Revoking access takes effect on the next download.** The download gate is not cached, unlike the Tile
  gateway's 60 s, though a presigned URL already handed out stays valid until it expires.
- Deferred, not rejected: self-signup with access requests, email invitations, email password reset, shareable
  expiring links, and per-file grants.

## Considered options

- **A fourth visibility tier.** Rejected. It would make "see" and "download" one axis again, and it could not
  express a `public` collection with restricted files or a `private` one shared with one partner.
- **Grants to "any signed-in user" or "all members".** Rejected as the only levels. The real case is named
  partners, and membership already covers staff.
- **Shareable tokens or links as the grant.** Rejected. They get forwarded, cannot be traced to a person, and
  revoking one cuts off everyone holding it.
- **Streaming bytes through Django.** Rejected. Multi-gigabyte files would tie up workers that serve the API.
- **Moving restricted files to a private bucket.** Rejected. Every switch becomes a copy job and a rewrite of
  asset keys, and Titiler's paths change under it.
- **nginx `auth_request` on `/georiva-assets/`.** Rejected. It would need the same policy change anyway, gives no
  download log, and keeps an unsigned URL in STAC that a client cannot tell is gated.
- **Per-collection gating of Titiler's export routes.** Rejected in favour of removing routes nobody uses.
