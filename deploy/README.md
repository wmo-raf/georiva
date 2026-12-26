# Deploying GeoRiva

A server holds no source code and builds nothing. CI publishes three images to
GitHub's container registry for every release:

| Image                                  |                                                     |
|----------------------------------------|-----------------------------------------------------|
| `ghcr.io/wmo-raf/georiva`              | Django/Wagtail app, Celery workers, event consumers |
| `ghcr.io/wmo-raf/georiva-titiler-app`  | Raster tile server                                  |
| `ghcr.io/wmo-raf/georiva-stac-browser` | STAC Browser                                        |

The server keeps a sparse checkout of this `deploy/` folder and the root
`.env.sample`, plus its own `.env`. Upgrading means picking a version: the
checkout moves to it, the images are pulled, the stack restarts.

```
georiva/                      sparse checkout, nothing else
├── .env.sample               the full list of settings, with safe defaults
└── deploy/
    ├── .env                  yours: this server's settings (gitignored)
    ├── docker-compose.yml    the stack, image-only
    ├── docker-compose.override.yml   yours, optional (gitignored)
    ├── plugins.toml          yours: source plugins to install (gitignored; see plugins.toml.sample)
    ├── deploy.sh             install / upgrade / rollback
    ├── docker/               yours: data — database, objects, media (gitignored)
    ├── nginx/  martin/       service config, owned by the release
    └── ...
```

Everything marked *yours* survives upgrades. Everything else belongs to the
release, and `deploy.sh` refuses to run if you have edited it — site changes go
in `.env` and `docker-compose.override.yml`.

## Versions

| Version       | Images                                    | Use                     |
|---------------|-------------------------------------------|-------------------------|
| `v0.7.0`      | the release tag, exactly as in git        | production              |
| `main`        | the tip of `main`, moves with every merge | a staging server        |
| `sha-abc1234` | one commit of `main`                      | pinning a staging build |

Releases are listed at <https://github.com/wmo-raf/georiva/releases>. There is
no `latest`: a server always names the version it runs.

## Requirements

- Linux, amd64, with Docker Engine and the Compose plugin (`docker compose version`)
- Git 2.35 or newer (`sparse-checkout set --no-cone`)
- Ports 80 (and 443 for TLS) reachable, and DNS for your domain — see [TLS](#tls)
- About 10 GB of disk for images, plus whatever your data needs

## First install

```bash
git clone --filter=blob:none --no-checkout https://github.com/wmo-raf/georiva.git
cd georiva
git sparse-checkout set --no-cone '/deploy/' '/.env.sample'
git checkout v0.7.0
cp .env.sample deploy/.env
```

**Fill in `deploy/.env`.** Leave `GEORIVA_TAG` blank — `deploy.sh` writes it.
Every other blank either falls back to a safe default or stops `docker compose`
with a message saying what to set. At minimum:

| Setting                                                     |                                                                               |
|-------------------------------------------------------------|-------------------------------------------------------------------------------|
| `SECRET_KEY`                                                | a long random string: `openssl rand -base64 48`                               |
| `GEORIVA_DB_USER`, `GEORIVA_DB_PASSWORD`, `GEORIVA_DB_NAME` | database credentials (created on first start); [not every character works](#the-database-password), `openssl rand -hex 24` does |
| `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD`                    | object-store credentials (password at least 8 characters)                     |
| `GEORIVA_BASE_DOMAIN`                                       | e.g. `georiva.example.org`; organisations live at `<org>.georiva.example.org` |
| `MINIO_PUBLIC_ENDPOINT`                                     | `s3.<base domain>` — where push-feed senders upload                           |

Behind TLS also set `GEORIVA_SITE_PORT=443` and `MINIO_PUBLIC_ENDPOINT_USE_SSL=true`.
The base domain and all its subdomains are already allowed hosts and trusted
`https://` CSRF origins; `ALLOWED_HOSTS` and `CSRF_TRUSTED_ORIGINS` are only for
hostnames beyond those.

**Create the data directories.** The containers run as fixed users — the
GeoRiva image as uid 9999, the database as uid 1000 — and Docker would
otherwise create these as root, which neither can write to. The users need not
exist on the host; ownership is just a number.

```bash
cd deploy
sudo mkdir -p docker/static docker/media docker/backup docker/db_data
sudo chown 9999:9999 docker/static docker/media docker/backup
sudo chown 1000:1000 docker/db_data
```

(If you point `GEORIVA_*_VOLUME` in `.env` elsewhere, create those instead.
`deploy.sh` checks, and prints the exact command if one is missing.)

**Start it:**

```bash
./deploy.sh v0.7.0
docker compose logs -f georiva        # migrations run as it starts; wait for gunicorn
docker compose exec georiva python manage.py createsuperuser
```

The first start binds Wagtail's default Site to a *central* organisation on
your base domain (`GEORIVA_BOOTSTRAP_CENTRAL_ORG`). Further institutions get
their own organisation, and hostname, with `python manage.py create_organisation`.

Open `https://<base domain>/` — the admin is at `/admin/`, STAC Browser at `/stac-browser/`.

## Plugins

Source plugins (e.g. `georiva-source-cds`) are not in the published images. List the ones this server
needs in `deploy/plugins.toml`; they are installed once, into a volume every service shares:

```bash
cp plugins.toml.sample plugins.toml    # then add your plugins (git + tag, or url)
./deploy.sh v0.7.0                     # installs them as part of the upgrade
```

The one-shot `georiva-plugins` service does the installing (ADR 0035). It needs internet access at install time.
Details, limits and the settings a plugin may require:
[docs/plugins/installation.md](../docs/plugins/installation.md#servers-published-images).

To update a plugin, change its `tag` in `plugins.toml`, then:

```bash
./deploy.sh plugins                    # reinstalls, reports what changed, restarts what loads plugins
```

Not `docker compose up -d`: that reinstalls but leaves every running service on the old plugin code.
Details: [Updating a plugin](../docs/plugins/installation.md#updating-a-plugin).

## Upgrade

Coming from v0.6.0 or older, follow [the steps for it](#from-v060-or-older) instead of the last command here.

Read the release notes first: they call out anything to do by hand. Then back
up the database, because [migrations do not roll back](#rollback):

```bash
cd georiva/deploy
docker compose exec -T georiva-db sh -c 'pg_dump -U "$POSTGRES_USER" -Fc "$POSTGRES_DB"' > georiva-$(date +%F).dump
./deploy.sh v0.7.0
```

`deploy.sh`:

1. checks the data directories and that no release-owned file was edited;
2. fetches and checks out that version;
3. warns about settings the new `.env.sample` lists that your `.env` does not —
   copy over any you need from `../.env.sample`;
4. validates the compose file and the [database login](#the-database-password)
   against your `.env`, then pulls the images;
5. installs the plugins in `plugins.toml` for that version, beside the ones in
   use. This is the step that needs GitHub and PyPI;
6. restarts the stack (`docker compose up -d`), running any migrations. The web
   proxy and Martin are recreated when the release changes `nginx/nginx.conf` or
   `martin/config.yaml`, and left running when it does not. A worker first
   finishes what it is doing, for at most 5 minutes; what is not done by then
   goes back to the queue;
7. removes GeoRiva images older than the version it replaced.

If step 4 or 5 fails — a new required setting, images CI has not finished
publishing, a plugin that cannot be fetched or conflicts with the release —
nothing has restarted, and the checkout and `GEORIVA_TAG` are put back as they
were. So they are when you press Ctrl-C or lose the connection before step 6.

If step 6 fails, `deploy.sh` prints which service failed and the end of its log.
If the containers were already replaced, `.env` and the checkout stay on the new
version, and it prints the two ways on: fix the cause and run the same command
again, or [roll back](#rollback).

The app has 15 minutes to migrate and start. If `up` ends with `dependency failed
to start: container georiva-georiva-1 is unhealthy`, it took longer. Follow it with
`docker compose logs -f georiva`; once the app is up, run the same `./deploy.sh`
command again to start what was waiting for it.

### Good to know

Do not `git pull` or check out a version by hand first. Step 2 fetches the
version itself, and the checkout sits on a detached HEAD at the version it runs,
so there is no branch for `pull` to move — and moving the files without
`deploy.sh` leaves `GEORIVA_TAG` and the running images on the old version.

An upgrade runs with the `deploy.sh` you already have: the script reads itself
in full before step 2 replaces it. A change a release makes to `deploy.sh`
takes effect from the next run — a new subcommand is there as soon as the
upgrade finishes, a change to how upgrades work applies to the upgrade after
this one. A change to `docker-compose.yml` applies at once, whichever `deploy.sh`
runs.

**Recreating the proxy and Martin by hand.** To make both start again with the
`nginx/nginx.conf` and `martin/config.yaml` now in the checkout, whatever the
release:

```bash
docker compose up -d --force-recreate --no-deps georiva-web-proxy georiva-martin
```

### From v0.6.0 or older

This one upgrade has steps of its own, because the old `deploy.sh` runs it. From `deploy/`, after
the [backup](#upgrade), with the version you are going to in place of `<new version>`:

1. Read [the settings that now work](#settings-that-did-nothing-now-work) and correct your `.env`.
2. If `plugins.toml` lists plugins, install them beside the ones in use. This changes nothing
   that is running. Go on only if it ends with `install-plugins: installed`; otherwise see
   [below](#plugins-first).

   ```bash
   GEORIVA_TAG=<new version> docker compose run --rm --no-deps georiva-plugins \
       install-plugins --site /georiva/site-plugins/.prepared
   ```

3. Take [the queue](#the-queue) along, and upgrade. The site is down from the second command on.
   To leave the queue behind, run only the last one.

   ```bash
   GEORIVA_TAG=<new version> docker compose pull
   docker compose stop
   docker volume create --label com.docker.compose.project=georiva --label com.docker.compose.volume=georiva-redis georiva_georiva-redis
   docker run --rm --volumes-from "$(docker compose ps --all --quiet georiva-redis)" -v georiva_georiva-redis:/carried \
       --entrypoint cp redis:8.4.8-alpine3.22 -a /data/. /carried/
   ./deploy.sh <new version>
   ```

4. Look for [data the old release left wrong](#data-the-old-release-left-wrong).

#### Settings that did nothing now work

Older releases offered these in `.env.sample` and ignored them. Delete or correct any in your
`.env` whose value you do not want:

- **Email** (`SMTP_EMAIL_*`): email is now sent, password resets among it.
- **`DJANGO_ADMINS`**: these addresses are mailed when a page fails with an error.
  Anything in the value that is not an address is ignored.
- **`TIME_ZONE`, `LANGUAGE_CODE`**: the admin now starts in them, for every user who
  has not chosen their own under **Account**. Data times stay in UTC.
- **`WAGTAIL_SITE_NAME`, `WAGTAILADMIN_BASE_URL`**: the name the admin shows and the
  address in its emails.
- **`AWS_ACCESS_KEY_ID`**: now used with `AWS_SECRET_ACCESS_KEY`. With only one of the
  two set, the other still comes from `MINIO_ROOT_USER` or `MINIO_ROOT_PASSWORD`, so a
  leftover `AWS_ACCESS_KEY_ID` on the bundled storage is ignored, with a line in the
  app's log. The tile server now follows both too.
- **`CORS_ALLOWED_ORIGINS`**, and these with what `.env.sample` says of each:
  `GEORIVA_FETCH_RUN_DEAD_AFTER_SECONDS`, `GEORIVA_FETCH_RUN_HEARTBEAT_SECONDS`,
  `GEORIVA_FETCH_RATE_LIMIT_*`, `GEORIVA_TIMESERIES_MAX_DIRECT_ASSETS`,
  `GEORIVA_TIMESERIES_STORE_*`.
- **`GEORIVA_WEB_APP_PATH_PREFIX`, `GEORIVA_WEB_APP_MOUNTS`**: plugin apps move to the
  addresses these give. An empty `GEORIVA_WEB_APP_PATH_PREFIX=` puts them at the site
  root; delete the line to keep them under `/app/`.
- **`GEORIVA_GUNICORN_TIMEOUT`**: a web worker that does not answer is replaced after
  this many seconds, 300 unless set. It was always 30.

`DEBUG` and `AWS_STORAGE_BUCKET_NAME` are gone from `.env.sample`. They still do
nothing, and can stay in your `.env`.

#### Plugins first

The old `deploy.sh` does not install the plugins before it restarts the stack, so a plugin that
cannot be installed takes the site down. If step 2 ends with an error, do not upgrade yet: fix
`plugins.toml`, or wait for the network. If you upgraded without it and the site is down,
`./deploy.sh <old version>` brings it back.

#### The queue

Redis holds the tasks and storage events still waiting. Up to v0.6.0 its data was in a volume
without a name; it is now in `georiva-redis`, which starts empty, so a plain upgrade leaves what
is waiting behind.

If `deploy.sh` stops before the restart, `docker compose up -d` brings the old version
back with its queue; run all of step 3 again for the next attempt. If it was killed there, by
Ctrl-C or a lost connection, the old script leaves `.env` on the new version: run
`./deploy.sh <old version>` first.

After a rollback to v0.6.0 the same applies to upgrading again: run all of it, or tasks
from before the rollback can come back and run late. If the copy says `are the same file`,
Redis is on the new volume already, and there is nothing to copy.

If you leave the queue behind, the sweeps, most of them every 5 minutes, find again
the files that arrived, the fetch runs that stopped, and the area statistics missing from
the last 7 days. What they do not find:

- derived products that had not started: `docker compose exec georiva python manage.py run_product --all`
  makes what is missing;
- a model run someone asked to delete, or a harvest or retry someone asked for: ask again;
- files of deleted items, which stay in storage:
  `docker compose exec georiva python manage.py cleanup_asset_orphans --all` lists them, and
  `--apply` deletes them, those of deleted collections included. It keeps what was written in the
  last 24 hours;
- a collection's extent after items were deleted: `manage.py recalculate_extents`;
- older area statistics, if boundaries had just been loaded again: `manage.py compute_boundary_stats --all`.

#### Data the old release left wrong

Three of the bugs fixed in this release left something behind. The upgrade does not repair it.

- **Files and dates of deleted items.** Up to v0.6.0 every `docker compose down` emptied the queue,
  and with it the deletions still waiting. Run the two commands for deleted items' files and for
  extents [above](#the-queue) once. The timeseries stores of deleted *collections* are not files of
  items: list the folders that belong to none, in
  `docker compose exec georiva python manage.py shell`:

  ```python
  from georiva.core.models import Collection
  from georiva.core.storage import storage
  from georiva.timeseries_store.models import TimeseriesStore

  owned = {f"{c.catalog.storage_prefix}/{c.slug}" for c in Collection.objects.all()}
  bucket = storage.zarr
  for org in bucket.list_directories():
      for catalog in bucket.list_directories(org):
          for folder in bucket.list_directories(catalog):
              used = TimeseriesStore.objects.filter(repo_path__startswith=f"{folder}/").exists()
              if folder not in owned and not used:
                  print(folder)
  ```

  Check the list, then delete a folder's files with
  `for key in bucket.list_keys(folder): bucket.delete(key)`, naming the folder yourself.
- **Harvest feeds' windows.** On a feed's settings the dates were read in the time zone the user had
  chosen under **Account**, not in UTC: midnight typed in Nairobi was stored as 21:00 UTC the day
  before. Dates given in the wizard were right. They are now shown in UTC: open **Settings →
  Schedule** of each harvest feed and correct any that is some hours off. The next harvest adds the
  items that were missing; ones outside the corrected window stay until you delete them.
- **Plugins built into your own image** (`plugins/install_plugin.sh`) from a git repository not on
  GitHub: the tag was ignored and the default branch installed. Build the image again. If that branch
  was ahead of the tag, its migrations have run: pin a tag that has them.

## Upgrading the database image

The database (`timescale/timescaledb-ha`) and Redis images are pinned to tags
that never move, so a deploy changes them only when a release changes the pin.
When it does, the release notes say so, `deploy.sh` warns
`the database image changes: … -> …`, and the database container is recreated
on the new image. Take the dump [above](#upgrade) first.

A new image that ships a newer TimescaleDB or PostGIS keeps running the
extension versions the database already has, because the image still carries
the old libraries. To move to the new ones, update the extensions by hand,
directly on `georiva-db` (not through PgBouncer), with
`ALTER EXTENSION timescaledb UPDATE` as the first command of a fresh session:

```bash
docker compose exec georiva-db sh -c 'psql -X -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "ALTER EXTENSION timescaledb UPDATE;"'
docker compose exec georiva-db sh -c 'psql -X -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "SELECT postgis_extensions_upgrade();"'
docker compose exec georiva-db sh -c 'psql -X -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "\dx"'
```

**Extension updates are one-way.** Once updated, a database may not start on an
older image that lacks the new libraries — see [Rollback](#rollback).

## Rollback

The same command, with the version you came from:

```bash
./deploy.sh v0.5.0
```

The previous version's images are kept, so they need no download. Plugins are
installed again for the older version, which needs the network, unless the upgrade
failed before it replaced them. The proxy
and Martin go back to the older release's config files too. After a rollback
to v0.5.0 or older, [recreate them by hand](#upgrade) as well.

**Migrations do not roll back.** Code is rolled back, the database is not: if
the newer release migrated the database, the older code may not run against
it. Restore the dump you took [before upgrading](#upgrade) before rolling back
across a migration. Objects in MinIO are not
touched by migrations; `docker/minio/` is backed up as plain files.

**Database image pins roll back too.** If the older release pins an older
database image, `deploy.sh` warns that the image changes, and the database is
recreated on it. If you [updated the extensions](#upgrading-the-database-image)
since, Postgres may refuse to start on the older image: deploy the newer
release again, or restore the dump taken before the extension update.

## Overrides

Site-specific changes to the stack go in `docker-compose.override.yml`, which
compose merges over `docker-compose.yml` on its own:

```bash
cp docker-compose.override.sample.yml docker-compose.override.yml
```

The sample has commented examples: joining an existing Docker network,
publishing the database or MinIO console on loopback for an SSH tunnel, and
resource limits. Settings go in `.env`, not here.

Only the web proxy publishes a host port (`GEORIVA_WEB_PROXY_PORT`, default
80). The database, MinIO, Redis and the app servers are reachable only inside
the stack's own network.

## TLS

TLS terminates **in front of** this stack: a host-level reverse proxy or load
balancer (Caddy, Traefik, nginx, a cloud LB) holds the certificates and forwards
plain HTTP to `GEORIVA_WEB_PROXY_PORT`. Do not edit `nginx/nginx.conf` for it —
the file belongs to the release, carries GeoRiva's routing, and is replaced on
every upgrade.

The front proxy must answer for, and forward with the original `Host` header:

- `<base domain>` — the central organisation
- `*.<base domain>` — every other organisation (a wildcard certificate)
- `s3.<base domain>` — push-feed uploads; needs no body-size limit and long timeouts

and set `X-Forwarded-Proto: https`. Then set `GEORIVA_SITE_PORT=443` and
`MINIO_PUBLIC_ENDPOINT_USE_SSL=true` in `.env` and re-run `./deploy.sh <current version>`.
If the front proxy runs in Docker on the same host, the override sample shows
how to put both on one network. If you choose a different `GEORIVA_WEB_PROXY_PORT`
so the front proxy can take 80/443, remember `GEORIVA_SITE_PORT` is the port
*users* see (443), not that one.

## Settings to know about

- **Base domain.** Set `GEORIVA_BASE_DOMAIN` before first start. Each organisation's
  hostname is written once, when it is created. If you change the domain later, every
  organisation stays on the old one, so run
  `docker compose exec georiva python manage.py sync_site_domains --from <old domain>`.
  It can be run again safely. If the domain was set with capital letters on an earlier
  release and every page is a 404, run it with `--from` the domain you already use.
  Wildcard DNS (and TLS) for `*.<base domain>` is needed.
- **HTTPS.** Set `GEORIVA_SITE_PORT=443`. Without it the APIs hand out `http://` links,
  which STAC Browser refuses to follow. If organisations already exist, also run
  `manage.py sync_site_ports`.
- **`MINIO_PUBLIC_ENDPOINT`.** Use `s3.<base domain>`, with the port if it is not 80 or
  443. Senders and public asset URLs use it to reach storage. Set
  `MINIO_PUBLIC_ENDPOINT_USE_SSL=true` once TLS is in place.
- **Email.** Set `SMTP_EMAIL_HOST`, its user and password. The port is 587 unless you
  set it, and TLS follows the port: 465 uses it from the start, 587 starts it after
  connecting, 25 does without. Many mail servers accept only their own addresses as the
  sender: set `SMTP_EMAIL_FROM` if the user name is not one. Test it with
  `docker compose exec georiva python manage.py sendtestemail you@example.org`. A
  password reset email links to the hostname the user asked on.
- **`DJANGO_ADMINS`.** Addresses, comma-separated: `ops@example.org,Amina <amina@example.org>`.
- **Time zone and language.** `TIME_ZONE` (`Africa/Nairobi`) and `LANGUAGE_CODE` (`fr`)
  are what the admin starts in; each user can choose their own under **Account**, which lists
  the languages there are (`pt` is Portugal's, `pt-br` Brazil's). Any other leaves the admin
  in English, with a line in the app's log. Times
  that name data, such as a model run's, are UTC everywhere.
- **`GEORIVA_TASK_CONTEXT_MODE`.** `strict` (the default) rejects queued tasks that
  carry no context, which tasks queued by older releases do not. Empty the task queues
  before upgrading to `strict`, or run `warn` until they are empty.

### The database password

The login goes into connection strings and PgBouncer's files as you write it, where some
characters mean something else. `deploy.sh` stops before changing anything if one that
cannot work is used:

| Setting                | Cannot contain                                                                    |
|------------------------|-----------------------------------------------------------------------------------|
| `GEORIVA_DB_PASSWORD`  | `/` `?` `#` `[` `]` `"`, or `%` followed by two of `0-9 a-f A-F`                  |
| `GEORIVA_DB_USER`      | the same, `:` and spaces                                                          |
| `GEORIVA_DB_NAME`      | anything but letters, digits, `_`, `.` and `-`                                    |

With `@` in the user or the password everything works but Martin, which draws the maps of
area statistics; `deploy.sh` warns. `openssl rand -hex 24` makes a password that always works.

These three are used once, to create the database on the first start. Changing them in
`.env` later does **not** change the database, and the app is then locked out. To change
the password of a server that has data:

```bash
docker compose exec georiva-db sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "\password"'   # asks for the new one, twice
# put the same one in .env as GEORIVA_DB_PASSWORD, then at once:
./deploy.sh "$(sed -n 's/^GEORIVA_TAG=//p' .env | tail -n 1)"
```

The site cannot connect to the database between the two. To change the user or the name, dump the
database and restore it into a new one.

If it was the **first install** that failed and there is no data to keep, stop the stack
(`docker compose down`), correct `.env`, empty the database folder (`docker/db_data`, or
your `GEORIVA_DB_VOLUME`) and run `deploy.sh` again.

## Day to day

Run from `deploy/`:

```bash
docker compose ps                     # what is running
docker compose logs -f --tail 100 georiva-celery-ingestion-worker
docker compose exec georiva bash      # a shell in the app container
docker compose restart georiva-celery-processing-worker
```

Stopping or restarting a worker can take up to 5 minutes: it finishes what it is doing,
or puts it back on the queue. Do not shorten that with `--timeout`, or with
`docker kill`: work a killed worker held can wait 7 hours before it is tried again.

The version a server runs is the `GEORIVA_TAG` that `deploy.sh` wrote into `.env`:

```bash
grep GEORIVA_TAG .env
```

After editing `.env`, apply it by re-running the version already running:

```bash
./deploy.sh "$(sed -n 's/^GEORIVA_TAG=//p' .env | tail -n 1)"
```

That validates the new `.env` before anything restarts, then recreates the
services whose settings changed. For a release tag the GeoRiva images are the
ones already on the server; for `main` it moves to whatever `main` is now.

## Queued work

Redis holds the tasks and storage events still waiting, and the app's cache, in the volume
`georiva_georiva-redis`. They survive an upgrade, a restart and `docker compose down`, but not
`docker compose down --volumes`. There is no need to back it up.

Redis writes its data to disk when it is stopped. While it runs it does so once an hour if
anything changed, every 5 minutes after 100 changes and every minute after 10,000. If it is
killed or the server loses power, tasks queued since the last write are lost, and ones
finished since then can run again. What is found again by itself, and what is not, is
listed under [The queue](#the-queue).

To empty the queue, for example after restoring an older database dump, whose tasks would
be about data that is no longer there:

```bash
docker compose down
docker volume rm georiva_georiva-redis
docker compose up -d
```

## For maintainers

- Images are published by the `publish` job in `.github/workflows/ci.yml`, once
  every other check is green: `main` and `sha-<short>` on pushes to main, the tag
  itself on a `v*` tag.
- A new package on ghcr.io starts **private**. After the first publish, make
  each of the three public once: the org's **Packages** tab → package →
  **Package settings** → **Change visibility**.
- `docker-compose.yml` here is the image-only copy of the root one. CI's
  `compose-drift` job fails when they diverge; see
  `.github/scripts/check-compose-drift.sh` for the differences it allows. The same
  script fails when `.env.sample` offers a setting no compose file uses, or compose
  passes the app or the tile server one its code does not read.
- After editing `nginx/nginx.conf` or `martin/config.yaml`, run
  `just deploy-config-hashes` and commit the compose files with it. Compose does
  not notice a changed bind-mounted file, so each of the two services carries
  its file's hash in a label, and that is what recreates it. The same CI job
  fails when a hash is stale, or when a service mounts another file of the
  release without one.
- `just deploy-test` runs `deploy.sh` against throwaway releases: upgrade,
  rollback, re-run, deploys that fail or are killed, the commands above for v0.6.0, database logins that cannot work, and queued work
  kept across all of them. `just install-plugin-test` runs the
  build-time `plugins/install_plugin.sh` against a local git repository.
