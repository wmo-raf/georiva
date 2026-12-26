import os
import sys
from pathlib import Path

import dj_database_url
from corsheaders.defaults import default_headers

from georiva.config.env import Env, as_looked_up, warn
from georiva.version import VERSION

PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BASE_DIR = os.path.dirname(PROJECT_DIR)

# Quick-start development settings - unsuitable for production
# See https://docs.djangoproject.com/en/5.0/howto/deployment/checklist/

env = Env()

dev_env_path = os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(BASE_DIR))), ".env")

if os.path.isfile(dev_env_path):
    # reading .env file
    Env.read_env(dev_env_path)

# dev.py turns it on. Not a setting of .env: in production it would show a stranger the
# app's settings and source on every error.
DEBUG = False

INSTALLED_APPS = [
    "wagtail.contrib.forms",
    "wagtail.contrib.redirects",
    "wagtail.contrib.settings",
    "wagtail.embeds",
    "wagtail.sites",
    "wagtail.users",
    "wagtail.snippets",
    "wagtail.documents",
    "wagtail.images",
    "wagtail.search",
    "wagtail.admin",
    "wagtail",
    "modelcluster",
    "taggit",
    "django_filters",
    "django_extensions",
    "django.contrib.admin",
    "django.contrib.auth",
    "django.contrib.contenttypes",
    "django.contrib.sessions",
    "django.contrib.messages",
    "django.contrib.staticfiles",
    "django.contrib.postgres",
    "django.contrib.gis",
    "django_cleanup",
    "rest_framework",
    "corsheaders",
    "adminboundarymanager",
    "django_countries",
    "django_celery_beat",
    "django_celery_results",
    "wagtailiconchooser",
    "wagtailfontawesomesvg",
    "wagtail_color_panel",
    # third-party utilities
    "task_ferry",
    # georiva
    "georiva.events",
    "georiva.core",
    "georiva.processing",
    "georiva.formats",
    "georiva.ingestion",
    "georiva.analysis.timeseries",
    "georiva.analysis.zonal_stats",
    "georiva.api",
    "georiva.stac",
    "georiva.edr",
    "georiva.wmts",
    "georiva.visualization",
    "georiva.sources",
    "georiva.harvest",
    "georiva.organisations",
    "georiva.accounts",
    "georiva.downloads",
    "georiva.timeseries_store",
    # pages
    "georiva.pages.home",
    "georiva.pages.datasets",
]

GEORIVA_PLUGIN_DIRS = env.list("GEORIVA_PLUGIN_DIRS", default=["/georiva/plugins", "/georiva/site-plugins/src"])

# Automatically include the dev-plugins directory when it exists (bind-mounted in dev).
# Mirrors the GEORIVA_DEV_PLUGIN_DIR used by install_dev_plugins in utils.sh.
_dev_plugin_dir = os.environ.get("GEORIVA_DEV_PLUGIN_DIR", "/georiva/dev-plugins")
if Path(_dev_plugin_dir).exists() and _dev_plugin_dir not in GEORIVA_PLUGIN_DIRS:
    GEORIVA_PLUGIN_DIRS.append(_dev_plugin_dir)


def _discover_plugin_apps(plugin_folder):
    """Resolve a plugin checkout dir into ``(sys_path_entry, [app_module_names])``.

    The Django app/import name is derived from the package *contents*, not the
    checkout folder name — so a plugin repo can live under any directory name
    (e.g. the hyphenated git-repo name ``georiva-source-cds``) and still load as
    its real import package (``georiva_source_cds``).

    Layouts supported:
      - src layout:  ``<folder>/src/<pkg>/__init__.py``  (path entry ``<folder>/src``)
      - package dir: ``<folder>/<pkg>/__init__.py``       (path entry ``<folder>``)
      - bare package: ``<folder>/__init__.py``            (path entry parent of
                                                           ``<folder>``, app ``<folder>.name``)
    """
    _skip_suffixes = (".egg-info", ".dist-info")

    def _packages_under(base):
        return sorted(
            child.name
            for child in base.iterdir()
            if child.is_dir()
            and not child.name.startswith(".")
            and not child.name.endswith(_skip_suffixes)
            and (child / "__init__.py").exists()
        )

    src = plugin_folder / "src"
    if src.is_dir():
        apps = _packages_under(src)
        if apps:
            return str(src), apps
    apps = _packages_under(plugin_folder)
    if apps:
        return str(plugin_folder), apps
    if (plugin_folder / "__init__.py").exists():
        return str(plugin_folder.parent), [plugin_folder.name]
    return None, []


GEORIVA_PLUGIN_FOLDERS = []
for plugin_dir in GEORIVA_PLUGIN_DIRS:
    plugin_dir = Path(plugin_dir)
    if plugin_dir.exists():
        # Skip hidden dirs (.idea, .git, .DS_Store…) that can sit alongside plugin
        # packages when the whole dev-plugins folder is bind-mounted.
        GEORIVA_PLUGIN_FOLDERS.extend(f for f in plugin_dir.iterdir() if f.is_dir() and not f.name.startswith("."))

# Derive each plugin's importable app module name from its contents (not its
# folder name) and make it importable even when not pip-installed (dev bind-mounts).
GEORIVA_PLUGIN_NAMES = []
# App name -> checkout folder, so ``georiva_plugin_info.json`` (which sits at the
# checkout root, beside ``src/``) can be found from the app name later.
GEORIVA_PLUGIN_FOLDER_BY_APP = {}
for _plugin_folder in GEORIVA_PLUGIN_FOLDERS:
    _path, _apps = _discover_plugin_apps(_plugin_folder)
    if _path and _path not in sys.path:
        sys.path.append(_path)
    GEORIVA_PLUGIN_NAMES.extend(_apps)
    for _app in _apps:
        GEORIVA_PLUGIN_FOLDER_BY_APP[_app] = str(_plugin_folder)

# Turn missing required plugin env vars (``requires_env``) from a warning into an
# error in ``manage.py check`` / migrate / runserver. Off by default: a hard fail
# can wedge container startup.
GEORIVA_STRICT_PLUGIN_ENV = env.bool("GEORIVA_STRICT_PLUGIN_ENV", default=False)

if GEORIVA_PLUGIN_NAMES:
    print(f"Loaded GeoRiva plugins: {','.join(GEORIVA_PLUGIN_NAMES)}")
    INSTALLED_APPS.extend(GEORIVA_PLUGIN_NAMES)

MIDDLEWARE = [
    "corsheaders.middleware.CorsMiddleware",
    "django.middleware.security.SecurityMiddleware",
    "django.contrib.sessions.middleware.SessionMiddleware",
    "django.middleware.common.CommonMiddleware",
    "django.middleware.csrf.CsrfViewMiddleware",
    "django.contrib.auth.middleware.AuthenticationMiddleware",
    "django.contrib.messages.middleware.MessageMiddleware",
    "django.middleware.clickjacking.XFrameOptionsMiddleware",
    # After authentication: a signed-in user's own choice wins.
    "georiva.config.admin_locale.AdminLocaleMiddleware",
    # After authentication: the active organisation's role depends on request.user.
    "georiva.organisations.middleware.OrganisationMiddleware",
    # After that: page-tree scoping needs the organisation it resolved.
    "georiva.organisations.pages.OrgPageTreeMiddleware",
    # Likewise, for the admin routes that name an object by its model.
    "georiva.organisations.scoping.OrgNamedObjectMiddleware",
    # After both: the event context carries the user and the organisation they resolved.
    "georiva.events.middleware.EventContextMiddleware",
    "wagtail.contrib.redirects.middleware.RedirectMiddleware",
]

ROOT_URLCONF = "georiva.config.urls"

TEMPLATES = [
    {
        "BACKEND": "django.template.backends.django.DjangoTemplates",
        "DIRS": [
            os.path.join(PROJECT_DIR, "templates"),
        ],
        "APP_DIRS": True,
        "OPTIONS": {
            "context_processors": [
                "django.template.context_processors.debug",
                "django.template.context_processors.request",
                "django.contrib.auth.context_processors.auth",
                "django.contrib.messages.context_processors.messages",
                "georiva.config.context_processors.georiva_settings",
            ],
        },
    },
]

WSGI_APPLICATION = "georiva.config.wsgi.application"
ASGI_APPLICATION = "georiva.config.asgi.application"

# Database
# https://docs.djangoproject.com/en/5.2/ref/settings/#databases

DB_CONNECTION_MAX_AGE = env.int("DB_CONNECTION_MAX_AGE", default=0)
DB_CONN_HEALTH_CHECKS = env.bool("DB_CONN_HEALTH_CHECKS", default=False)
# Default True: the app always connects through PgBouncer in transaction pooling
# mode, where server-side cursors break mid-iteration (InvalidCursorName).
# Set to False only when connecting to Postgres directly.
DB_DISABLE_SERVER_SIDE_CURSORS = env.bool("DB_DISABLE_SERVER_SIDE_CURSORS", default=True)
DB_SSL_REQUIRE = env.bool("DB_SSL_REQUIRE", default=False)

DATABASES = {
    "default": dj_database_url.config(
        "DATABASE_URL",
        conn_max_age=DB_CONNECTION_MAX_AGE,
        conn_health_checks=DB_CONN_HEALTH_CHECKS,
        disable_server_side_cursors=DB_DISABLE_SERVER_SIDE_CURSORS,
        ssl_require=DB_SSL_REQUIRE,
    )
}

# Password validation
# https://docs.djangoproject.com/en/5.2/ref/settings/#auth-password-validators

AUTH_PASSWORD_VALIDATORS = [
    {
        "NAME": "django.contrib.auth.password_validation.UserAttributeSimilarityValidator",
    },
    {
        "NAME": "django.contrib.auth.password_validation.MinimumLengthValidator",
    },
    {
        "NAME": "django.contrib.auth.password_validation.CommonPasswordValidator",
    },
    {
        "NAME": "django.contrib.auth.password_validation.NumericPasswordValidator",
    },
]

# Internationalization
# https://docs.djangoproject.com/en/5.2/topics/i18n/

# Not the operator's to change: data times are UTC, and content is in the language the
# database was made with. TIME_ZONE and LANGUAGE_CODE in .env are what the admin shows
# (config/admin_locale.py says why).
LANGUAGE_CODE = "en-us"

TIME_ZONE = "UTC"

GEORIVA_ADMIN_LANGUAGE = env.language("LANGUAGE_CODE", default="en")
GEORIVA_ADMIN_TIME_ZONE = env.time_zone("TIME_ZONE", default="UTC")

USE_I18N = True

USE_TZ = True

# Static files (CSS, JavaScript, Images)
# https://docs.djangoproject.com/en/5.2/howto/static-files/

STATICFILES_FINDERS = [
    "django.contrib.staticfiles.finders.FileSystemFinder",
    "django.contrib.staticfiles.finders.AppDirectoriesFinder",
]

STATICFILES_DIRS = [
    os.path.join(PROJECT_DIR, "static"),
]

STATIC_ROOT = env.str("STATIC_ROOT", default=os.path.join(BASE_DIR, "static"))
STATIC_URL = "/static/"

MEDIA_ROOT = env.str("MEDIA_ROOT", default=os.path.join(BASE_DIR, "media"))
MEDIA_URL = "/media/"

# Storage backend selection
GEORIVA_STORAGE_BACKEND = env("GEORIVA_STORAGE_BACKEND", default="local")

# Local storage settings
GEORIVA_STORAGE_ROOT = env("GEORIVA_STORAGE_ROOT", default=os.path.join(BASE_DIR, "georiva_data"))

# S3/MinIO settings
AWS_ACCESS_KEY_ID = env.verbatim("AWS_ACCESS_KEY_ID", default=None)
AWS_SECRET_ACCESS_KEY = env.verbatim("AWS_SECRET_ACCESS_KEY", default=None)
# Compose fills in the bundled storage's login for whichever of the two .env leaves out.
# Its password goes with its user only, so a key set without a secret is left aside, as it
# always was. titiler-app/app/config.py does the same.
if AWS_SECRET_ACCESS_KEY and AWS_SECRET_ACCESS_KEY == env.verbatim("MINIO_ROOT_PASSWORD"):
    if AWS_ACCESS_KEY_ID != env.verbatim("MINIO_ROOT_USER"):
        warn("AWS_ACCESS_KEY_ID is set without AWS_SECRET_ACCESS_KEY; using MINIO_ROOT_USER and its password")
    AWS_ACCESS_KEY_ID = env.verbatim("MINIO_ROOT_USER")
AWS_S3_REGION_NAME = env("AWS_S3_REGION_NAME", default="us-east-1")
AWS_S3_ENDPOINT_URL = env("AWS_S3_ENDPOINT_URL", default=None)  # For MinIO
AWS_S3_CUSTOM_DOMAIN = env("AWS_S3_CUSTOM_DOMAIN", default=None)
AWS_DEFAULT_ACL = env("AWS_DEFAULT_ACL", default=None)
AWS_QUERYSTRING_AUTH = env.bool("AWS_QUERYSTRING_AUTH", default=True)
AWS_S3_FILE_OVERWRITE = env.bool("AWS_S3_FILE_OVERWRITE", default=True)
AWS_S3_SIGNATURE_VERSION = env("AWS_S3_SIGNATURE_VERSION", default="s3v4")
AWS_S3_ADDRESSING_STYLE = env("AWS_S3_ADDRESSING_STYLE", default="path")

MINIO_REDIS_ARN = env("MINIO_REDIS_ARN", default="arn:minio:sqs::primary:redis")

MINIO_PUBLIC_ENDPOINT = env.str("MINIO_PUBLIC_ENDPOINT", default="localhost:9000")
MINIO_PUBLIC_ENDPOINT_USE_SSL = env.bool("MINIO_PUBLIC_ENDPOINT_USE_SSL", default=False)

# How long a presigned URL the Download gate hands out stays good, in minutes
# (ADR 0057 §5). Short on purpose: a forwarded link should go stale quickly.
GEORIVA_DOWNLOAD_URL_EXPIRY_MINUTES = env.int("GEORIVA_DOWNLOAD_URL_EXPIRY_MINUTES", default=5)

# =============================================================================
# Bucket Configuration
# =============================================================================

GEORIVA_BUCKETS = {
    "incoming": {
        "name": "georiva-incoming",
    },
    "sources": {
        "name": "georiva-sources",
    },
    "archive": {
        "name": "georiva-archive",
    },
    "assets": {
        "name": "georiva-assets",
        "overrides": {
            "custom_domain": f"{MINIO_PUBLIC_ENDPOINT}/georiva-assets",
            "querystring_auth": False,
            "url_protocol": "https:" if MINIO_PUBLIC_ENDPOINT_USE_SSL else "http:",
        },
    },
    "zarr": {
        "name": "georiva-zarr",
    },
    # Data re-exported in a foreign reader's own format. Private and
    # notification-free on purpose: a publication's own writes must never
    # arrive back at the ingestion consumer as a file to ingest.
    "publications": {
        "name": "georiva-publications",
    },
    # Deliveries refused out of incoming (ADR 0034). Private and notification-free:
    # the Sweep and the consumer must never see a file that was turned away.
    "quarantine": {
        "name": "georiva-quarantine",
    },
    # A derived product's previews (ADR 0066 §25): one unit's result, drawn for the admin's
    # map. Private and notification-free; every object expires a day after it is written.
    "previews": {
        "name": "georiva-previews",
    },
}

GEORIVA_ASSETS_BUCKET = GEORIVA_BUCKETS.get("assets", {}).get("name")
GEORIVA_PUBLICATIONS_BUCKET = GEORIVA_BUCKETS.get("publications", {}).get("name")

# How many cells wide at most a derived product's preview reads each field (ADR 0066 §25).
GEORIVA_PREVIEW_MAX_WIDTH = env.int("GEORIVA_PREVIEW_MAX_WIDTH", default=512)

# =============================================================================
# Zarr Analysis-Ready Store
# =============================================================================

GEORIVA_ZARR_BUCKET = GEORIVA_BUCKETS.get("zarr", {}).get("name")
GEORIVA_ZARR_TIME_CHUNK = env.int("GEORIVA_ZARR_TIME_CHUNK", default=1)
GEORIVA_ZARR_ENABLED = env.bool("GEORIVA_ZARR_ENABLED", default=True)

# =============================================================================
# Storage Backends
# =============================================================================

# Common S3/MinIO options (shared across all buckets)
_S3_OPTIONS = {
    "region_name": AWS_S3_REGION_NAME,
    "endpoint_url": AWS_S3_ENDPOINT_URL,
    "custom_domain": AWS_S3_CUSTOM_DOMAIN,
    "default_acl": AWS_DEFAULT_ACL,
    "querystring_auth": AWS_QUERYSTRING_AUTH,
    "file_overwrite": AWS_S3_FILE_OVERWRITE,
    "signature_version": AWS_S3_SIGNATURE_VERSION,
    "addressing_style": AWS_S3_ADDRESSING_STYLE,
}

if GEORIVA_STORAGE_BACKEND == "s3":
    STORAGES = {
        "default": {
            "BACKEND": "django.core.files.storage.FileSystemStorage",
        },
        "staticfiles": {
            "BACKEND": "django.contrib.staticfiles.storage.StaticFilesStorage",
        },
    }

    # Register one Django storage backend per bucket
    for _key, _bucket_conf in GEORIVA_BUCKETS.items():
        _options = {
            **_S3_OPTIONS,
            "bucket_name": _bucket_conf["name"],
            **_bucket_conf.get("overrides", {}),
        }

        STORAGES[f"georiva-{_key}"] = {
            "BACKEND": "storages.backends.s3boto3.S3Boto3Storage",
            "OPTIONS": _options,
        }

else:
    # Local filesystem — each bucket maps to a subdirectory
    STORAGES = {
        "default": {
            "BACKEND": "django.core.files.storage.FileSystemStorage",
        },
        "staticfiles": {
            "BACKEND": "django.contrib.staticfiles.storage.StaticFilesStorage",
        },
    }

    for _key, _bucket_conf in GEORIVA_BUCKETS.items():
        _bucket_name = _bucket_conf.get("name")
        STORAGES[f"georiva-{_key}"] = {
            "BACKEND": "django.core.files.storage.FileSystemStorage",
            "OPTIONS": {
                "location": os.path.join(GEORIVA_STORAGE_ROOT, _bucket_name),
                "base_url": f"/storage/{_bucket_name}/",
            },
        }

# Django sets a maximum of 1000 fields per form by default, but particularly complex page models
# can exceed this limit within Wagtail's page editor.
DATA_UPLOAD_MAX_NUMBER_FIELDS = 10_000

# Tenancy
# Every organisation is served from <slug>.<GEORIVA_BASE_DOMAIN>; the central org
# sits on the apex itself. One login covers the whole instance, so the session and
# CSRF cookies are scoped to the parent domain — except on a single-label base
# domain such as "localhost", where browsers reject a dotted cookie domain.
GEORIVA_BASE_DOMAIN = as_looked_up(env.str("GEORIVA_BASE_DOMAIN", default="localhost"))
GEORIVA_SITE_PORT = env.int("GEORIVA_SITE_PORT", default=80)

# Where the Wagtail admin is mounted (see config/urls.py). Every URL under it is
# tenant work, which is what lets OrganisationMiddleware gate the whole prefix on
# membership in one place.
GEORIVA_ADMIN_PATH_PREFIX = "/admin/"

# Where a plugin's app is served from (ADR 0039). The prefix is reserved for
# plugin pages, so a page route cannot take a path core answers or a page slug an
# editor chose; emptying it mounts apps at the site root, which shares a space
# with the page tree and is the operator's own call. `GEORIVA_WEB_APP_MOUNTS`
# renames one plugin's mount — `georiva_forecast_viewer=viewer` serves it at
# `/app/viewer/` — because the address an organisation gives its users is theirs
# to pick, not the plugin's.
GEORIVA_WEB_APP_PATH_PREFIX = os.environ.get("GEORIVA_WEB_APP_PATH_PREFIX", "app/")  # not `env`: blank is no prefix
GEORIVA_WEB_APP_MOUNTS = env.dict("GEORIVA_WEB_APP_MOUNTS", default={})

# First setup binds Wagtail's default Site to an ordinary "central" organisation
# on the base domain, so a single-institution install needs no tenancy ceremony.
GEORIVA_BOOTSTRAP_CENTRAL_ORG = env.bool("GEORIVA_BOOTSTRAP_CENTRAL_ORG", default=True)
GEORIVA_CENTRAL_ORG_SLUG = env.str("GEORIVA_CENTRAL_ORG_SLUG", default="central")

# The two ways a caller identifies itself on the data planes: an API key for
# scripts (QGIS, notebooks, cron) and a session cookie for the portal. Both only
# establish *who* is asking — what they may see is decided per request by
# organisations.access, so the order here is about precedence, not privilege: an
# explicitly presented key wins over whatever cookie the browser happened to
# send. DRF's BasicAuthentication default is deliberately dropped; passwords over
# the API were never a supported way in.
REST_FRAMEWORK = {
    "DEFAULT_AUTHENTICATION_CLASSES": [
        "georiva.accounts.authentication.ApiKeyAuthentication",
        "rest_framework.authentication.SessionAuthentication",
    ],
    # The OpenAPI description of DRF views (``@extend_schema``), drf-spectacular's.
    "DEFAULT_SCHEMA_CLASS": "drf_spectacular.openapi.AutoSchema",
}

# A web page on another origin may send a key in ``X-API-Key``, as it already may
# in ``Authorization``, which is one of the defaults. The name is
# ``accounts.authentication.HEADER``, which cannot be imported here.
CORS_ALLOW_HEADERS = (*default_headers, "x-api-key")

# Tests run against a host that must belong to an organisation, so the runner
# points GEORIVA_BASE_DOMAIN at "testserver" before building the test database.
# Affects `georiva test` only — nothing here changes how the app runs.
TEST_RUNNER = "georiva.config.test_runner.GeoRivaTestRunner"

if "." in GEORIVA_BASE_DOMAIN:
    SESSION_COOKIE_DOMAIN = f".{GEORIVA_BASE_DOMAIN}"
    CSRF_COOKIE_DOMAIN = f".{GEORIVA_BASE_DOMAIN}"

# A rejected POST gets the same branded page as the other errors. Set here rather
# than left at Django's default because the stock page is bare, and the commonest
# cause on this instance — a sign-in or sign-out form left open until its token
# lapsed — is fixed by a reload the user has to be told about. The 403 and 404
# handlers live in config/urls.py; CSRF's is a setting because it is dispatched by
# middleware rather than by the URL resolver.
CSRF_FAILURE_VIEW = "georiva.config.views.csrf_failure"

# Wagtail settings

WAGTAIL_SITE_NAME = env.verbatim("WAGTAIL_SITE_NAME", default="GeoRiva")
# Page moderation workflows are not used: pages are published by their editors.
# Off, Wagtail draws no Workflows menu entries and no moderation panels. The
# org-scoped moderation panels in organisations/dashboard.py stay, idle, so
# turning this back on reopens no leak between organisations (ADR 0016).
WAGTAIL_WORKFLOW_ENABLED = False

# Search
# https://docs.wagtail.org/en/stable/topics/search/backends.html
WAGTAILSEARCH_BACKENDS = {
    "default": {
        "BACKEND": "wagtail.search.backends.database",
    }
}

# Base URL to use when referring to full URLs within the Wagtail admin backend -
# e.g. in notification emails. Don't include '/admin' or a trailing slash. By default the
# base domain, at the port and scheme users reach it on (``GEORIVA_SITE_PORT``).
_scheme = "https" if GEORIVA_SITE_PORT == 443 else "http"
_port = "" if GEORIVA_SITE_PORT in (80, 443) else f":{GEORIVA_SITE_PORT}"
WAGTAILADMIN_BASE_URL = env.verbatim(
    "WAGTAILADMIN_BASE_URL", default=f"{_scheme}://{GEORIVA_BASE_DOMAIN}{_port}"
).rstrip("/")

WAGTAILADMIN_USER_PASSWORD_RESET_FORM = "georiva.accounts.forms.PasswordResetForm"

# Email. Without a host, Django's own default: a mail server on localhost:25, which no
# container has, so nothing is sent.
EMAIL_HOST = env.verbatim("EMAIL_HOST", default="localhost")
EMAIL_HOST_USER = env.verbatim("EMAIL_HOST_USER")
EMAIL_HOST_PASSWORD = env.verbatim("EMAIL_HOST_PASSWORD")
EMAIL_PORT, EMAIL_USE_TLS = 25, False
if env.verbatim("EMAIL_HOST"):
    # 587 is the port mail is handed in on, and starts TLS after connecting.
    _tls = env.bool("EMAIL_USE_TLS", default=None)
    EMAIL_PORT = env.int("EMAIL_PORT", default=25 if _tls is False else 587)
    EMAIL_USE_TLS = EMAIL_PORT == 587 if _tls is None else _tls
# 465 is TLS from the first byte. Django refuses both at once.
EMAIL_USE_SSL = EMAIL_PORT == 465
EMAIL_USE_TLS = EMAIL_USE_TLS and not EMAIL_USE_SSL
# Some requests send mail while the user waits; the default is to wait for ever.
EMAIL_TIMEOUT = 20

# Django's defaults end in @localhost, which most mail servers refuse.
DEFAULT_FROM_EMAIL = env.verbatim(
    "DEFAULT_FROM_EMAIL",
    default=EMAIL_HOST_USER if "@" in EMAIL_HOST_USER else f"noreply@{GEORIVA_BASE_DOMAIN}",
)
SERVER_EMAIL = DEFAULT_FROM_EMAIL

# Who is mailed when a page fails with an error (Django's ``mail_admins`` log handler).
ADMINS = env.addresses("DJANGO_ADMINS")
EMAIL_SUBJECT_PREFIX = f"[{WAGTAIL_SITE_NAME}] "

# Allowed file extensions for documents in the document library.
# This can be omitted to allow all files, but note that this may present a security risk
# if untrusted users are allowed to upload files -
# see https://docs.wagtail.org/en/stable/advanced_topics/deploying.html#user-uploaded-files
WAGTAILDOCS_EXTENSIONS = ["csv", "docx", "key", "odt", "pdf", "pptx", "rtf", "txt", "xlsx", "zip"]

REDIS_HOST = env.str("REDIS_HOST", "georiva-redis")
REDIS_PORT = env.str("REDIS_PORT", "6379")
REDIS_USERNAME = env.str("REDIS_USER", "")
REDIS_PASSWORD = env.str("REDIS_PASSWORD", "")
REDIS_PROTOCOL = env.str("REDIS_PROTOCOL", "redis")
REDIS_URL = env.str(
    "REDIS_URL",
    f"{REDIS_PROTOCOL}://{REDIS_USERNAME}:{REDIS_PASSWORD}@{REDIS_HOST}:{REDIS_PORT}/0",
)

CACHES = {
    "default": {
        "BACKEND": "django_redis.cache.RedisCache",
        "LOCATION": REDIS_URL,
        "OPTIONS": {"CLIENT_CLASS": "django_redis.client.DefaultClient"},
        "KEY_PREFIX": "georiva-default-cache",
        "VERSION": VERSION,
    },
}

# How long one organisation's anonymous WMTS capabilities document is held
# (#361). Legacy clients re-fetch it on every connection and it enumerates
# every valid time and every run of every visible collection, so it is built
# once and shared. The cost is a document that lags: an item ingested now
# appears when the entry expires and no sooner — minutes, not hours, so the
# newest run is never far behind. 0 switches the cache off entirely.
GEORIVA_WMTS_CAPABILITIES_CACHE_SECONDS = env.int("GEORIVA_WMTS_CAPABILITIES_CACHE_SECONDS", default=300)

# The most Remote assets one timeseries request may read (ADR 0043). Each
# remote timestep is its own upstream range read, made while the caller waits,
# so a request over a deep remote archive is asked to narrow its time range
# rather than left to hold a web worker for the length of the archive. One that
# names a time to stay `around` is narrowed for it, here and at the two caps below:
# the steps nearest that time that fit are read (#1084).
GEORIVA_TIMESERIES_MAX_REMOTE_ASSETS = env.int("GEORIVA_TIMESERIES_MAX_REMOTE_ASSETS", default=366)

# The most local timesteps one timeseries request may read by Direct read
# (ADR 0058, #902), counted after the newest run wins. Each is its own COG
# read, made while the caller waits; a longer range is refused or narrowed as
# above, unless an admin switches its Collection to Full Zarr. Separate from the
# Remote bound: a local read is cheaper than an upstream one.
GEORIVA_TIMESERIES_MAX_DIRECT_ASSETS = env.int("GEORIVA_TIMESERIES_MAX_DIRECT_ASSETS", default=200)

# The most steps of an Upstream store one timeseries request may read (#780),
# counted after the newest run wins. Each is a whole field fetched and decoded
# while the caller waits, two for a vector Variable.
GEORIVA_TIMESERIES_MAX_STORE_STEPS = env.int("GEORIVA_TIMESERIES_MAX_STORE_STEPS", default=250)

# How many timeseries requests read an Upstream store at once, across the
# instance (#780). A whole run takes a minute or two and up to about 1 GB in a web
# process; one over the limit is told to try again.
GEORIVA_TIMESERIES_MAX_CONCURRENT_STORE = env.int("GEORIVA_TIMESERIES_MAX_CONCURRENT_STORE", default=2)

# How long after a calendar period ends its Timeseries store chunk waits for
# late files before it is written (ADR 0058 §7, #909) — for a Collection without
# runs on Full Zarr. A file arriving later still is read directly until its
# period is rewritten.
GEORIVA_TIMESERIES_STORE_PERIOD_GRACE_HOURS = env.int("GEORIVA_TIMESERIES_STORE_PERIOD_GRACE_HOURS", default=48)

# Days of history a Timeseries store keeps (ADR 0058, #913). A daily job expires
# older snapshots and deletes the chunks only they referenced (a rewritten run's
# old values). Long enough that no read or write in flight is still using one.
GEORIVA_TIMESERIES_STORE_SNAPSHOT_RETENTION_DAYS = env.int(
    "GEORIVA_TIMESERIES_STORE_SNAPSHOT_RETENTION_DAYS", default=7
)

# The sweep for missing zonal statistics dispatches nothing while more than this
# many tasks wait on georiva-bookkeeping (ADR 0065 §11, #981): a run it thinks
# lost is most likely still in that queue.
GEORIVA_ZONAL_STATS_SWEEP_MAX_BACKLOG = env.int("GEORIVA_ZONAL_STATS_SWEEP_MAX_BACKLOG", default=100)

# How many area statistics are computed at once for people viewing an area map,
# across the instance (ADR 0065 §5). Each holds a whole field in a web process.
GEORIVA_AREA_STATISTICS_MAX_CONCURRENT = env.int("GEORIVA_AREA_STATISTICS_MAX_CONCURRENT", default=2)

# The same for virtual forecasts, read from their Upstream store (#984): apart, so
# that an Upstream that is slow to answer holds up nobody viewing a file.
GEORIVA_AREA_STATISTICS_MAX_CONCURRENT_UPSTREAM = env.int("GEORIVA_AREA_STATISTICS_MAX_CONCURRENT_UPSTREAM", default=2)

CELERY_BROKER_URL = REDIS_URL
CELERY_BROKER_CONNECTION_RETRY_ON_STARTUP = True
CELERY_BEAT_SCHEDULER = "django_celery_beat.schedulers:DatabaseScheduler"

# Where a task declaring no queue goes, Celery's own daily ``backend_cleanup`` of task results
# among them. Celery's default queue, ``celery``, is one no worker consumes (#1081).
CELERY_TASK_DEFAULT_QUEUE = "georiva-default"

CELERY_SINGLETON_BACKEND_CLASS = "georiva.celery_singleton_backend.RedisBackendForSingleton"

CELERY_RESULT_BACKEND = "django-db"
CELERY_RESULT_EXTENDED = True

CELERY_CACHE_BACKEND = "default"

# Late ack — task only acknowledged after completion.
# If worker crashes mid-task, the message returns to the queue.
CELERY_TASK_ACKS_LATE = True

# Reject tasks back to queue on worker lost (OOM kill, SIGKILL). There is no limit to
# how often, and they go to the head of the queue: a task that can exhaust the worker's
# memory, and holds no lock that ends its second run, turns this off (ADR 0071).
CELERY_TASK_REJECT_ON_WORKER_LOST = True

# "Run now" and a run's retry are fetches too, in a task of django-task-ferry's own.
# Declared as sources.tasks.RECOVERED_BY_SWEEP declares the scheduled ones.
CELERY_TASK_ANNOTATIONS = {
    "task_ferry.tasks.run_async_job": {"acks_late": False, "reject_on_worker_lost": False},
}

# How long a worker asked to stop lets its running tasks finish, before it stops them and
# hands their messages back to the queue (config/celery.py, ADR 0071). Shorter than
# `stop_grace_period` in the compose files, after which Docker kills the worker and a
# message it held is not delivered again until `visibility_timeout`, below.
GEORIVA_CELERY_WORKER_STOP_SECONDS = env.int("GEORIVA_CELERY_WORKER_STOP_SECONDS", default=240)

# Prefetch 1 task at a time per worker slot.
# Prevents one worker from hoarding tasks while others are idle.
CELERY_WORKER_PREFETCH_MULTIPLIER = 1

# A fetch run stuck in RUNNING longer than this is declared dead by the
# crash-recovery sweep (sources.acquisition_recovery), however its heartbeat
# reads: the backstop for a loop that hangs in a live worker. Must comfortably exceed
# the longest legitimate fetch run — a false "dead" verdict enqueues a
# duplicate run racing the live one.
GEORIVA_FETCH_RUN_STALE_AFTER_HOURS = env.int("GEORIVA_FETCH_RUN_STALE_AFTER_HOURS", 6)
# The worker running a fetch run re-stamps its heartbeat this often; a running
# run whose heartbeat has been quiet this long is dead — its worker is gone — and
# the sweep interrupts it then, not after the age limit above (ADR 0031 §9).
GEORIVA_FETCH_RUN_HEARTBEAT_SECONDS = env.int("GEORIVA_FETCH_RUN_HEARTBEAT_SECONDS", 60)
GEORIVA_FETCH_RUN_DEAD_AFTER_SECONDS = env.int("GEORIVA_FETCH_RUN_DEAD_AFTER_SECONDS", 300)

# A fetch run stops after this many consecutive transient failures (timeouts,
# dropped connections, 5xx): the source is down, and every remaining file would
# fail the same way. Any success or file-scoped failure resets the count (#478).
GEORIVA_FETCH_CIRCUIT_BREAKER_THRESHOLD = env.int("GEORIVA_FETCH_CIRCUIT_BREAKER_THRESHOLD", 3)
# Wall-clock budget for one fetch run; checked before each file starts (#479). A run
# that reaches it completes with what it fetched; its retry carries on.
GEORIVA_FETCH_RUN_MAX_SECONDS = env.int("GEORIVA_FETCH_RUN_MAX_SECONDS", 7200)
# A source answering 429 (too many requests) is waited on and asked again for the
# same file, up to this many times, before the run stops: its Retry-After when it
# gives one, else the default, never longer than the cap.
GEORIVA_FETCH_RATE_LIMIT_WAITS = env.int("GEORIVA_FETCH_RATE_LIMIT_WAITS", 3)
GEORIVA_FETCH_RATE_LIMIT_DEFAULT_WAIT_SECONDS = env.int("GEORIVA_FETCH_RATE_LIMIT_DEFAULT_WAIT_SECONDS", 60)
GEORIVA_FETCH_RATE_LIMIT_MAX_WAIT_SECONDS = env.int("GEORIVA_FETCH_RATE_LIMIT_MAX_WAIT_SECONDS", 300)
# How many times a failed run's lineage is retried (5, 15, 45, 120 minutes apart);
# the run that fails after that is parked. Crash recovery shares the cap (#480).
GEORIVA_FETCH_RUN_MAX_RETRIES = env.int("GEORIVA_FETCH_RUN_MAX_RETRIES", 4)

# With acks_late, Redis redelivers an unacked message after visibility_timeout
# (default 1h) — which would duplicate-execute any legitimate task running
# longer than that, and race the stale-run sweep after a crash. Keep it above
# the sweep threshold so the sweep is the sole, deliberate recovery mechanism.
CELERY_BROKER_TRANSPORT_OPTIONS = {
    "visibility_timeout": (GEORIVA_FETCH_RUN_STALE_AFTER_HOURS + 1) * 3600,
}

CELERY_BEAT_SCHEDULE = {}

# ---------------------------------------------------------------------------
# django-task-ferry
# ---------------------------------------------------------------------------
TASK_FERRY = {
    "EXECUTOR": "task_ferry.executors.celery.CeleryExecutor",
    "CELERY_QUEUE": "georiva-ingestion",
    "PROGRESS_CACHE_TIMEOUT": 7200,  # 2 hours
    "JOB_EXPIRY_DAYS": 14,
}

GEORIVA_LOG_LEVEL = env.str("GEORIVA_LOG_LEVEL", "INFO")
GEORIVA_DATABASE_LOG_LEVEL = env.str("GEORIVA_DATABASE_LOG_LEVEL", "ERROR")
# The derivation engine emits verbose step-by-step + progress logs at INFO;
# set this to DEBUG to also see per-unit input_hash / output routing detail,
# independently of the rest of the app's level.
GEORIVA_PROCESSING_LOG_LEVEL = env.str("GEORIVA_PROCESSING_LOG_LEVEL", "INFO")

# "text" (default) or "json". JSON makes the Correlation id a queryable field.
GEORIVA_LOG_FORMAT = env.str("GEORIVA_LOG_FORMAT", "text")

# How a chained task treats missing propagated context (ADR 0030): "strict" raises;
# "warn" logs an error, counts it and continues as ``system:unpropagated``.
# Strict is the default — the unpropagated metric read zero for a full release.
# Drain the queues before upgrading: tasks queued by an older release carry no
# headers. Set "warn" to restore the lenient behaviour.
GEORIVA_TASK_CONTEXT_MODE = env.str("GEORIVA_TASK_CONTEXT_MODE", "strict")

LOGGING = {
    "version": 1,
    "disable_existing_loggers": False,
    "filters": {
        "event_context": {"()": "georiva.events.logs.EventContextFilter"},
    },
    "formatters": {
        "console": {
            "format": (
                "%(levelname)s %(asctime)s [cid=%(correlation_id)s] %(task)s%(name)s.%(funcName)s:%(lineno)s- "
                "%(message)s "
            )
        },
        "json": {"()": "georiva.events.logs.JsonFormatter"},
    },
    "handlers": {
        "console": {
            "class": "logging.StreamHandler",
            "formatter": "json" if GEORIVA_LOG_FORMAT == "json" else "console",
            "filters": ["event_context"],
        },
    },
    "loggers": {
        "django.db.backends": {
            "handlers": ["console"],
            "level": GEORIVA_DATABASE_LOG_LEVEL,
            "propagate": True,
        },
        # Derivation engine (derived products' runs). Dedicated level
        # so the step-by-step + progress logs can be turned up on their own.
        "georiva.processing": {
            "handlers": ["console"],
            "level": GEORIVA_PROCESSING_LOG_LEVEL,
            "propagate": False,
        },
        # Scanners send wrong hostnames all day. Logged, and not mailed to DJANGO_ADMINS
        # as Django's own errors are.
        "django.security.DisallowedHost": {
            "handlers": ["console"],
            "propagate": False,
        },
    },
    "root": {
        "handlers": ["console"],
        "level": GEORIVA_LOG_LEVEL,
    },
}

# Temp directory for intermediate files processing.
GEORIVA_TEMP_DIR = env("GEORIVA_TEMP_DIR", default="/var/tmp/georiva")

# Pixel threshold above which variable processing switches to chunked mode.
# 4096×4096 = 16M pixels ≈ 64MB float32 per array.
# Increase for machines with more RAM, decrease for constrained workers.
GEORIVA_CHUNK_THRESHOLD_PIXELS = env.int("GEORIVA_CHUNK_THRESHOLD_PIXELS", default=4096 * 4096)
