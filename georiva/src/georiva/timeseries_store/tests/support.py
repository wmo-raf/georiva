"""A forecast Collection on Full Zarr, with its local COGs and its Timeseries store on disk (ADR 0058).

Builds on the Direct-read tests' :class:`LocalCollectionMixin`: the same assets
bucket on a real filesystem, the same ``self.opened`` record of every COG
opened. The zarr bucket is a folder too, so the store is a real Icechunk
repository. Closing a run goes through ``RunIngestion.close``, as a closer
would; the store update it dispatches runs eagerly, and ``self.dispatched``
counts the dispatches.
"""

import shutil
import tempfile
from unittest import mock

from django.conf import settings
from django.test import override_settings

from georiva.analysis.timeseries.tests import LocalCollectionMixin
from georiva.core.models import Collection
from georiva.core.storage import storage
from georiva.ingestion.models import RunIngestion


def zarr_bucket_away():
    """The zarr bucket cannot be listed for the length of the block."""
    return mock.patch.object(storage.zarr.storage, "listdir", side_effect=OSError("storage is away"))


class FullZarrCollectionMixin(LocalCollectionMixin):
    def setUp(self):
        super().setUp()
        self.zarr_root = tempfile.mkdtemp(prefix="georiva-zarr-")
        self.addCleanup(shutil.rmtree, self.zarr_root, ignore_errors=True)
        override = override_settings(
            STORAGES={
                **settings.STORAGES,
                "georiva-zarr": {
                    "BACKEND": "django.core.files.storage.FileSystemStorage",
                    "OPTIONS": {"location": self.zarr_root},
                },
            }
        )
        override.enable()
        self.addCleanup(override.disable)
        storage.forget_buckets()
        self.addCleanup(storage.forget_buckets)

        Collection.objects.filter(pk=self.collection.pk).update(
            is_forecast=True, timeseries_route=Collection.TimeseriesRoute.FULL_ZARR
        )
        self.collection.refresh_from_db()

        from georiva.timeseries_store.tasks import update_timeseries_store

        self.dispatched = []

        def run_eagerly(*args):
            self.dispatched.append(args)
            return update_timeseries_store.apply(args=args, throw=False)

        self.enterContext(mock.patch.object(update_timeseries_store, "delay", side_effect=run_eagerly))

    def add_run(self, reference_time, bases: dict, *, variable=None) -> None:
        """One run's steps: ``{valid time: grid base}`` (of ``self.variable`` unless another ``variable`` is named)."""
        for time, base in bases.items():
            self.add_step(time, base, reference_time=reference_time, variable=variable)

    def open_run(self, reference_time) -> RunIngestion:
        run, _ = RunIngestion.objects.get_or_create(collection=self.collection, reference_time=reference_time)
        return run

    def close_run(self, reference_time) -> RunIngestion:
        """Close the run as a closer does, and let its store update run."""
        run = self.open_run(reference_time)
        with self.captureOnCommitCallbacks(execute=True):
            run.close(RunIngestion.Closer.DECLARED_SET)
        run.refresh_from_db()
        return run
