"""Loading boundaries again keeps every catalog clipped to them (#1074, bug 35).

The boundaries here are real shapefiles taken through the admin's own pages, and the data
real NetCDF files taken through ingestion. A field holds each cell's own place
(``1000 * latitude + longitude``), so what a COG kept, and where, shows in its cells.
"""

import html
import io
import json
import os
import tempfile
import zipfile
from datetime import UTC, datetime
from pathlib import Path
from unittest import mock

import geopandas as gpd
import numpy as np
import xarray as xr
from adminboundarymanager.models import AdminBoundary, AdminBoundarySettings, Country
from django.contrib.auth import get_user_model
from django.contrib.auth.models import Permission
from django.contrib.gis.geos import GEOSGeometry
from django.core.files.uploadedfile import SimpleUploadedFile
from django.test import TestCase
from django.urls import reverse
from django_redis import get_redis_connection
from shapely.geometry import box
from wagtail.models import Site

from georiva.core.machine_plane.palette_cache import variable_cache_key
from georiva.core.models import Asset, Catalog, Collection, Unit, Variable
from georiva.core.storage import BucketType, storage
from georiva.core.testing import sign_in_member
from georiva.ingestion.models import FileIngestion
from georiva.ingestion.service import IngestionService
from georiva.organisations.testing import dial_org, make_organisation
from georiva.processing.engine import catalog_clipper

TIME = datetime(2026, 1, 1, tzinfo=UTC)
LATS = np.arange(6.5, -2.0, -1.0, dtype="float32")
LONS = np.arange(28.5, 38.0, 1.0, dtype="float32")


def ell(west):
    """A 4 by 4 degree square at ``west`` without its north-east quarter: a shape its box is not."""
    return box(west, 0, west + 4, 4).difference(box(west + 2, 2, west + 4, 4))


#: The region the catalogs clip to, as first loaded and as the newer file draws it.
OLD, NEW = ell(30), ell(31)


def shapefile(regions, level=1, country="KE"):
    """A zipped shapefile in the package's generic form: ``[(code, name, shape)]``."""
    columns = {"NAME_0": "Kenya", "GID_0": country}
    if level:
        columns |= {f"NAME_{level}": [r[1] for r in regions], f"GID_{level}": [r[0] for r in regions]}
    frame = gpd.GeoDataFrame(columns, index=range(len(regions)), geometry=[r[2] for r in regions], crs="EPSG:4326")
    packed = io.BytesIO()
    with tempfile.TemporaryDirectory() as folder, zipfile.ZipFile(packed, "w") as archive:
        frame.to_file(Path(folder) / "regions.shp")
        for path in Path(folder).iterdir():
            archive.write(path, path.name)
        # The package reads the upload before it is flushed, which a small file does not survive.
        archive.writestr("padding.bin", os.urandom(20_000))
    return SimpleUploadedFile("regions.zip", packed.getvalue(), content_type="application/zip")


class BoundaryFixture(TestCase):
    def setUp(self):
        self.site = Site.objects.get(is_default_site=True)
        self.settings_row = AdminBoundarySettings.objects.update_or_create(
            site=self.site, defaults={"data_source": "generic", "countries_must_share_boundaries": False}
        )[0]
        self.country = Country.objects.create(parent=self.settings_row, country="KE")
        self.kenya = make_organisation("kenya")
        self.igad = make_organisation("igad")
        dial_org(self.client, "kenya")
        self.client.force_login(get_user_model().objects.create_superuser("root", "root@example.com", "pw"))
        self.old = self.boundary("KE01", OLD)
        self.other = self.boundary("KE02", box(35, 0, 37, 2))

    def boundary(self, code, shape, level=1, country="KE"):
        codes = {f"gid_{level}": code, f"name_{level}": f"Region {code}"} if level else {}
        return AdminBoundary.objects.create(
            name_0="Kenya",
            gid_0=country,
            level=level,
            geom=GEOSGeometry(f"MULTIPOLYGON({shape.wkt.removeprefix('POLYGON ')})", srid=4326),
            **codes,
        )

    def make_catalog(self, name="WRF", *, organisation=None, clip_mode="mask", boundary=None):
        catalog = Catalog.objects.create(
            organisation=organisation or self.kenya,
            name=name,
            slug=name.lower(),
            file_format="netcdf",
            clip_mode=clip_mode,
            boundary=boundary,
        )
        collection = Collection.objects.create(catalog=catalog, name="surface", slug="surface")
        unit, _ = Unit.objects.get_or_create(name="Kelvin", defaults={"symbol": "K"})
        Variable.objects.create(
            collection=collection,
            slug="place",
            name="place",
            source_unit=unit,
            unit=unit,
            sources=[("primary", {"source_name": "place"})],
        )
        return catalog

    def load(self, regions, **kwargs):
        """The instance admin loads a boundary file; the page they end on."""
        level = kwargs.get("level", 1)
        with self.captureOnCommitCallbacks(execute=True):
            return self.client.post(
                reverse("adminboundarymanager_load_boundary"),
                {"country": "KE", "level": level, "file": shapefile(regions, **kwargs)},
                follow=True,
            )

    def told(self, response):
        return [html.unescape(str(message)).strip() for message in response.context["messages"]]

    def ingest(self, catalog):
        """One file of ``catalog`` through ingestion: the result, and the row that keeps it."""
        key = f"{catalog.storage_prefix}/surface/GR--20260101T0000--wrf.nc"
        origin = storage.bucket(BucketType.INCOMING)
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "wrf.nc"
            field = 1000 * LATS[:, None] + LONS[None, :]
            times = [np.datetime64(TIME.replace(tzinfo=None), "ns")]
            xr.Dataset(
                {"place": (("time", "lat", "lon"), field[None].astype("float32"))},
                coords={"time": times, "lat": LATS, "lon": LONS},
            ).to_netcdf(path, engine="netcdf4")
            origin.save(key, path.read_bytes())
        self.addCleanup(lambda: origin.exists(key) and origin.delete(key))
        FileIngestion.register(BucketType.INCOMING, key)
        return IngestionService().process_file(key), FileIngestion.objects.get(file_path=key)

    def assert_cut_to(self, catalog, west, *, masked=True):
        """The COG covers the shape at ``west`` and holds each cell's own place, inside the shape only."""
        result, _ = self.ingest(catalog)
        self.assertEqual(result.errors, [])
        asset = Asset.objects.get(item__collection__catalog=catalog)
        with storage.assets.open_raster(asset.href) as cog:
            np.testing.assert_allclose(tuple(cog.bounds), (west, 0, west + 4, 4), atol=1e-6)
            cells = cog.read(1)
        lats, lons = np.array([3.5, 2.5, 1.5, 0.5]), west + np.array([0.5, 1.5, 2.5, 3.5])
        expected = (1000 * lats[:, None] + lons[None, :]).astype("float32")
        if masked:
            expected[:2, 2:] = np.nan
        np.testing.assert_allclose(cells, expected, atol=0.01)


class LoadingBoundariesAgainTests(BoundaryFixture):
    def test_data_arriving_after_it_is_cut_to_the_new_shape(self):
        masked = self.make_catalog(boundary=self.old)
        boxed = self.make_catalog("Box", organisation=self.igad, clip_mode="bbox", boundary=self.old)

        self.load([("KE02", "East", box(35, 0, 37, 2)), ("KE01", "West", NEW)])

        self.assertFalse(AdminBoundary.objects.filter(pk=self.old.pk).exists())
        self.assert_cut_to(masked, 31)
        self.assert_cut_to(boxed, 31, masked=False)

    def test_the_admin_is_told_which_catalogs_were_linked_and_which_could_not_be(self):
        self.make_catalog(boundary=self.old)
        lost = self.make_catalog("ICON", organisation=self.igad, boundary=self.other)
        never = self.make_catalog("ERA5")

        told = self.told(self.load([("KE01", "West", NEW)]))

        self.assertIn("1 catalog was linked to the new boundary it is clipped to: WRF (kenya).", told)
        warning = next(message for message in told if "lost" in message)
        self.assertIn("ICON (igad), clipped to Kenya - Level 1 - Region KE02 (KE02)", warning)
        self.assertNotIn("ERA5", " ".join(told))
        lost.refresh_from_db()
        never.refresh_from_db()
        self.assertEqual((lost.boundary, lost.lost_boundary["code"]), (None, "KE02"))
        self.assertIsNone(never.lost_boundary)

    def test_a_catalog_left_out_once_is_linked_by_the_next_load_that_has_its_boundary(self):
        catalog = self.make_catalog(boundary=self.old)
        self.load([("KE02", "East", box(35, 0, 37, 2))])

        self.load([("KE01", "West", NEW)])

        self.assert_cut_to(catalog, 31)

    def test_a_country_is_the_same_whether_its_file_says_KE_or_KEN(self):
        country = self.boundary("", OLD, level=0, country="KEN")
        catalog = self.make_catalog(boundary=country)

        self.load([("", "", NEW)], level=0, country="KE")

        self.assert_cut_to(catalog, 31)

    def test_two_regions_with_the_same_code_are_not_guessed_between(self):
        catalog = self.make_catalog(boundary=self.old)

        told = self.told(self.load([("KE01", "West", NEW), ("KE01", "West again", OLD)]))

        self.assertTrue(any("WRF (kenya), clipped to" in message for message in told))
        self.assertTrue(self.ingest(catalog)[0].errors)

    def test_a_load_whose_catalogs_cannot_be_linked_is_undone(self):
        catalog = self.make_catalog(boundary=self.old)

        with mock.patch("georiva.core.boundaries._rows_of", side_effect=RuntimeError("connection lost")):
            told = self.told(self.load([("KE01", "West", NEW)]))

        self.assertEqual(set(AdminBoundary.objects.all()), {self.old, self.other})
        catalog.refresh_from_db()
        self.assertEqual((catalog.boundary, catalog.lost_boundary), (self.old, None))
        self.assertEqual(len(told), 1)
        self.assertIn("The boundaries were not loaded", told[0])

    def test_a_refused_file_changes_nothing(self):
        catalog = self.make_catalog(boundary=self.old)

        response = self.client.post(
            reverse("adminboundarymanager_load_boundary"),
            {"country": "KE", "level": 1, "file": SimpleUploadedFile("x.zip", b"not a zip" * 3000)},
        )

        self.assertEqual(response.status_code, 200)
        catalog.refresh_from_db()
        self.assertEqual((catalog.boundary, catalog.lost_boundary), (self.old, None))

    def test_the_statistics_it_deleted_are_computed_again(self):
        with mock.patch("georiva.analysis.zonal_stats.tasks.restore_boundary_stats.delay") as restore:
            self.load([("", "", NEW)], level=0)
            restore.assert_not_called()  # the first load of a level replaced nothing

            self.load([("KE01", "West", NEW)])
            restore.assert_called_once_with([1])


class TheMapsOutlineTests(BoundaryFixture):
    """The tile server reads the outline of a ``display`` catalog from Redis (ADR 0038)."""

    def outline(self, catalog):
        variable = Variable.objects.get(collection__catalog=catalog)
        payload = json.loads(get_redis_connection("default").get(variable_cache_key(variable)))
        return GEOSGeometry(json.dumps(payload["boundary"])).extent if "boundary" in payload else None

    def test_it_follows_the_boundary(self):
        with self.captureOnCommitCallbacks(execute=True):
            catalog = self.make_catalog(clip_mode="display", boundary=self.old)
        self.assertEqual(self.outline(catalog), (30, 0, 34, 4))

        self.load([("KE01", "West", NEW)])
        self.assertEqual(self.outline(catalog), (31, 0, 35, 4))

        with self.captureOnCommitCallbacks(execute=True):
            AdminBoundary.objects.all().delete()
        self.assertIsNone(self.outline(catalog))


class ALostBoundaryTests(BoundaryFixture):
    """A clip mode with the boundary deleted, however it was deleted."""

    def lose(self, **fields):
        catalog = self.make_catalog(boundary=self.old, **fields)
        AdminBoundary.objects.filter(pk=self.old.pk).delete()
        catalog.refresh_from_db()
        return catalog

    def test_its_files_fail_and_say_why_and_nothing_is_stored(self):
        for mode in ("bbox", "mask", "display"):
            with self.subTest(mode=mode):
                boundary = self.boundary(f"KE-{mode}", OLD)
                catalog = self.make_catalog(mode, clip_mode=mode, boundary=boundary)
                boundary.delete()

                result, row = self.ingest(catalog)

                self.assertFalse(result.success)
                self.assertIn(f"Region KE-{mode} (KE-{mode}), which is no longer loaded", result.errors[0])
                self.assertFalse(Asset.objects.filter(item__collection__catalog=catalog).exists())
                self.assertEqual([c.slug for c in row.collections.all()], ["surface"])

    def test_a_catalog_that_never_chose_one_keeps_ingesting_whole(self):
        catalog = self.make_catalog()

        result, _ = self.ingest(catalog)

        self.assertTrue(result.success, result.errors)
        with storage.assets.open_raster(Asset.objects.get().href) as cog:
            self.assertEqual(tuple(cog.bounds), (28, -2, 38, 7))

    def test_so_does_one_that_does_not_clip(self):
        catalog = self.lose(clip_mode="none")

        self.assertTrue(self.ingest(catalog)[0].success)

    def test_a_product_does_not_store_its_output_whole_either(self):
        with self.assertRaisesMessage(ValueError, "no longer loaded"):
            catalog_clipper(self.lose().collections.get())

    # -- the files that used up their attempts meanwhile

    def fail_for_good(self, catalog):
        """One file of ``catalog`` out of attempts for want of its boundary, and one that is broken."""
        result, row = self.ingest(catalog)
        FileIngestion.objects.filter(pk=row.pk).update(
            status="failed", retry_count=FileIngestion.MAX_RETRIES, error="; ".join(result.errors)
        )
        broken = FileIngestion.objects.create(
            bucket=BucketType.INCOMING,
            file_path=f"{catalog.storage_prefix}/surface/GR--20260102T0000--wrf.nc",
            status="failed",
            retry_count=FileIngestion.MAX_RETRIES,
            error="No timestamps found",
        )
        return row, broken

    def assert_revived_only(self, row, broken):
        """The Sweep takes ``row`` up again, with all its attempts."""
        self.assertEqual([(log.pk, log.retry_count) for log in FileIngestion.get_retryable()], [(row.pk, 0)])
        self.assertEqual(list(FileIngestion.get_permanently_failed()), [broken])

    def test_loading_the_boundary_again_gives_them_their_attempts_back(self):
        files = self.fail_for_good(self.lose())

        self.load([("KE01", "Region KE01", NEW)])

        self.assert_revived_only(*files)

    def test_so_does_choosing_another_or_not_to_clip(self):
        for choice in ({"boundary": self.other.pk, "clip_mode": "mask"}, {"boundary": "", "clip_mode": "none"}):
            with self.subTest(choice):
                FileIngestion.objects.all().delete()
                boundary = self.boundary(f"KE-{choice['clip_mode']}", OLD)
                catalog = self.make_catalog(choice["clip_mode"], boundary=boundary)
                boundary.delete()
                catalog.refresh_from_db()
                files = self.fail_for_good(catalog)

                self.clipping(catalog, **choice)

                self.assert_revived_only(*files)

    # -- taking the country out of the boundary settings

    def save_settings(self, **countries):
        """The boundary settings as posted by the browser, with Kenya in or out."""
        form = {
            "data_source": "generic",
            "countries-TOTAL_FORMS": 1,
            "countries-INITIAL_FORMS": 1,
            "countries-MIN_NUM_FORMS": 0,
            "countries-MAX_NUM_FORMS": 1000,
            "countries-0-id": self.country.pk,
            "countries-0-country": "KE",
            "countries-0-ORDER": 1,
            **countries,
        }
        url = reverse(
            "wagtailsettings:edit", args=["adminboundarymanager", "adminboundarysettings", self.settings_row.site_id]
        )
        with self.captureOnCommitCallbacks(execute=True):
            return self.client.post(url, form, follow=True)

    def on_the_central_site(self):
        """The boundary settings are the central organisation's site's (``instance_boundary_site``)."""
        self.client.defaults["HTTP_HOST"] = self.site.hostname
        return self.site.organisation

    def test_taking_the_country_out_says_who_lost_their_boundary(self):
        self.on_the_central_site()
        catalog = self.make_catalog(boundary=self.old)

        self.assertFalse(any("lost" in message for message in self.told(self.save_settings())))
        told = self.told(self.save_settings(**{"countries-0-DELETE": "on"}))

        self.assertFalse(AdminBoundary.objects.exists())
        self.assertTrue(any("WRF (kenya), clipped to Kenya - Level 1 - Region KE01" in m for m in told), told)
        self.assertIn("no longer loaded", self.ingest(catalog)[0].errors[0])

    def test_someone_else_is_told_of_their_own_organisations_only(self):
        central = self.on_the_central_site()
        self.make_catalog(boundary=self.old)
        self.make_catalog("ICON", organisation=central, boundary=self.old)
        user = sign_in_member(self.client, slug=central.slug)
        user.user_permissions.add(Permission.objects.get(codename="change_adminboundarysettings"))

        told = " ".join(self.told(self.save_settings(**{"countries-0-DELETE": "on"})))

        self.assertIn("ICON (", told)
        self.assertNotIn("WRF", told)

    # -- putting it right in the catalog's settings

    def clipping(self, catalog, **data):
        url = reverse("catalog_settings", kwargs={"catalog_pk": catalog.pk, "tab": "clipping"})
        return self.client.post(url, data) if data else self.client.get(url)

    def test_the_clipping_settings_say_which_boundary_is_gone(self):
        self.assertContains(self.clipping(self.lose()), "This catalog was clipped to Kenya - Level 1 - Region KE01")

    def test_choosing_another_boundary_settles_it(self):
        catalog = self.lose()
        new = self.boundary("KE09", NEW)

        self.clipping(catalog, boundary=new.pk, clip_mode="mask")

        self.assert_cut_to(catalog, 31)
        catalog.refresh_from_db()
        self.assertIsNone(catalog.lost_boundary)

    def test_saving_none_with_a_clip_mode_is_refused(self):
        catalog = self.lose()

        response = self.clipping(catalog, boundary="", clip_mode="mask")

        self.assertContains(response, "is no longer loaded. Choose a boundary, or")
        catalog.refresh_from_db()
        self.assertIsNotNone(catalog.lost_boundary)

    def test_choosing_not_to_clip_settles_it(self):
        catalog = self.lose()

        self.clipping(catalog, boundary="", clip_mode="none")

        catalog.refresh_from_db()
        self.assertEqual((catalog.clip_mode, catalog.lost_boundary), ("none", None))
        self.assertTrue(self.ingest(catalog)[0].success)
