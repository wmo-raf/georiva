"""
A collection takes a sibling's file only when it asked for the same content (#1076).

Two collections of a feed may name a file the same and mean different things by it:
ECMWF IFS picks the messages of a step per collection. A copy made by name alone gave
a collection a file without its variables, and its run a success.
"""

from unittest.mock import patch

from django.test import TestCase

from georiva.core.models import Catalog, Collection
from georiva.core.storage import BucketType, storage
from georiva.ingestion.models import FileIngestion
from georiva.organisations.testing import make_organisation
from georiva.sources.fetch.base import FileRequest
from georiva.sources.fetch.http import AuthenticatedHTTPFetchStrategy, HTTPFetchStrategy
from georiva.sources.loader import Loader
from georiva.sources.models import DataFeed, DataFeedCollectionLink, FetchedFile
from georiva.sources.source import BaseDataSource, DataSourceType

URL = "https://data.example/run/12h.grib2"


class SelectingStrategy(HTTPFetchStrategy):
    """Fetches the part of the published file the request selects, as ECMWF IFS does."""

    type = "selecting-http"
    label = "Selecting HTTP"

    def fetch(self, request, local_path):
        result = super().fetch(request, local_path)
        local_path.write_bytes(",".join(request.params["select"]).encode() * 1000)
        return result


class Source(BaseDataSource):
    type = "test-shared"
    label = "Shared files"
    name = "shared"
    source_type = DataSourceType.FORECAST

    def __init__(self, strategy, requests):
        super().__init__({}, strategy)
        self.requests = requests

    def generate_requests(self, *args, **kwargs):
        raise NotImplementedError

    def generate_requests_for_collection(self, collection, **kwargs):
        return list(self.requests)


class SourceThatCrops(Source):
    """Keeps only the request's variables of what it fetched."""

    def post_process_fetched_file(self, request, local_path):
        local_path.write_bytes(",".join(request.variables).encode() * 1000)
        return local_path, None


class Response:
    status_code = 200
    headers = {}

    def iter_content(self, chunk_size):
        yield b"whole file" * 1000


class FileSharedBetweenCollectionsTests(TestCase):
    def setUp(self):
        self.catalog = Catalog.objects.create(
            organisation=make_organisation(), name="Shared", slug="shared-files", file_format="grib2"
        )
        self.feed = DataFeed.objects.create(name="Feed", catalog=self.catalog)
        self.surface, self.levels = (self.collection(slug) for slug in ("surface", "levels"))
        self.bucket = storage.bucket(BucketType.SOURCES)
        self.downloads = []

        def get(session, url, **kwargs):
            self.downloads.append(url)
            return Response()

        self.enterContext(patch("requests.Session.get", get))

    def collection(self, slug):
        collection = Collection.objects.create(name=slug, slug=slug, catalog=self.catalog)
        DataFeedCollectionLink.objects.create(data_feed=self.feed, collection=collection, definition_key=slug)
        return collection

    def key(self, collection):
        return f"{self.catalog.storage_prefix}/{collection.slug}/12h.grib2"

    def request(self, *variables, url=URL, **params):
        return FileRequest(
            identifier="12h",
            filename="12h.grib2",
            params={"url": url, "requested_variables": list(variables), **params},
            variables=list(variables),
        )

    def fetch(self, collection, request, strategy=HTTPFetchStrategy, source=Source):
        self.addCleanup(self.bucket.delete, self.key(collection))
        result = Loader(source(strategy, [request]), collection, data_feed=self.feed).run()
        self.assertEqual((result.status, result.errors), ("success", []))
        return self.bucket.read_bytes(self.key(collection))

    def waits_for_extraction(self, collection):
        FileIngestion.objects.create(bucket=BucketType.SOURCES, file_path=self.key(collection))

    def test_another_selection_of_the_same_file_is_fetched(self):
        self.fetch(self.levels, self.request("t", select=["t"]), SelectingStrategy)

        held = self.fetch(self.surface, self.request("2t", select=["2t"]), SelectingStrategy)

        self.assertEqual(held, b"2t" * 1000)

    def test_another_selection_waiting_for_extraction_is_not_copied_either(self):
        self.fetch(self.levels, self.request("t", select=["t"]), SelectingStrategy)
        self.waits_for_extraction(self.levels)

        held = self.fetch(self.surface, self.request("2t", select=["2t"]), SelectingStrategy)

        self.assertEqual(held, b"2t" * 1000)

    def test_the_same_selection_is_copied(self):
        self.fetch(self.levels, self.request("t", select=["t"]), SelectingStrategy)
        self.fetch(self.surface, self.request("t", select=["t"]), SelectingStrategy)

        self.assertEqual(len(self.downloads), 1)

    def test_a_whole_file_is_downloaded_once_whatever_each_collection_reads_of_it(self):
        """ECMWF AIFS: one file per step, every variable inside."""
        for strategy in (HTTPFetchStrategy, AuthenticatedHTTPFetchStrategy):
            with self.subTest(strategy=strategy.__name__):
                self.downloads.clear()
                for collection in (self.surface, self.levels):
                    self.bucket.delete(self.key(collection))

                self.fetch(self.levels, self.request("t"), strategy)
                self.fetch(self.surface, self.request("2t"), strategy)

                self.assertEqual(len(self.downloads), 1)

    def test_a_file_of_the_same_name_at_another_address_is_fetched(self):
        self.fetch(self.levels, self.request("t"))
        self.fetch(self.surface, self.request("t", url="https://data.example/other/12h.grib2"))

        self.assertEqual(self.downloads, [URL, "https://data.example/other/12h.grib2"])

    def test_a_whole_file_the_source_then_changes_is_not_shared(self):
        self.fetch(self.levels, self.request("t"), source=SourceThatCrops)

        held = self.fetch(self.surface, self.request("2t"), source=SourceThatCrops)

        self.assertEqual(held, b"2t" * 1000)

    def test_the_sibling_that_holds_the_same_content_is_found_past_one_that_does_not(self):
        third = self.collection("third")
        self.fetch(self.levels, self.request("t", select=["t"]), SelectingStrategy)
        self.fetch(self.surface, self.request("2t", select=["2t"]), SelectingStrategy)
        self.waits_for_extraction(self.levels)
        self.waits_for_extraction(self.surface)

        held = self.fetch(third, self.request("2t", select=["2t"]), SelectingStrategy)

        self.assertEqual((held, len(self.downloads)), (b"2t" * 1000, 2))

    def test_a_file_nobody_can_say_the_request_of_is_not_copied(self):
        self.fetch(self.levels, self.request("t"))
        FetchedFile.objects.update(request_payload=None)

        self.fetch(self.surface, self.request("t"))

        self.assertEqual(len(self.downloads), 2)

    def test_the_request_compared_is_the_one_that_fetched_what_is_held(self):
        """The collection's choice changed, and its file was fetched again, since the first run."""
        self.fetch(self.levels, self.request("t", select=["t"]), SelectingStrategy)
        self.bucket.delete(self.key(self.levels))
        self.fetch(self.levels, self.request("q", select=["q"]), SelectingStrategy)
        # A later run plans it, finds it held, and skips it: that is not a fetch.
        Loader(Source(SelectingStrategy, [self.request("t", select=["t"])]), self.levels, data_feed=self.feed).run()

        held = self.fetch(self.surface, self.request("t", select=["t"]), SelectingStrategy)

        self.assertEqual(held, b"t" * 1000)
