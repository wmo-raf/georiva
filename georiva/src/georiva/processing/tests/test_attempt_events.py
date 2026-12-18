"""Derivation attempt history as Domain events (ADR 0030, #427), for a derived product's unit."""

import re
import uuid
from pathlib import Path
from unittest.mock import patch

from georiva.core.models import Asset, Collection, Item, ProductPublished
from georiva.events.context import current_context, new_context, use_context
from georiva.events.tasks import context_to_headers
from georiva.events.testing import event_context
from georiva.processing.models import DerivationAttemptFinished, DerivationRun
from georiva.processing.products import ensure_product_context
from georiva.processing.signals import unit_completed
from georiva.processing.units import unit_hash

from .workflow_data import LiveMeanTemperature


class AttemptEventTests(LiveMeanTemperature):
    def test_a_completed_attempt_snapshots_the_unit_and_publishes_the_product(self):
        with event_context(organisation_id=self.organisation.pk) as ctx:
            result = self.run_unit(origin=self.engine_type)

        attempt = DerivationAttemptFinished.objects.get()
        self.assertEqual(result.event_id, attempt.pk)
        self.assertEqual(attempt.outcome, "completed")
        self.assertEqual(attempt.engine_type, self.engine_type)
        self.assertEqual(attempt.digest, self.product.published_digest)
        self.assertEqual(attempt.attempt_number, 1)
        self.assertEqual(attempt.retry_reason, "initial")
        self.assertEqual(attempt.unit_key, self.unit)
        self.assertEqual(attempt.origin, self.engine_type)
        self.assertEqual(attempt.produced_item_id, result.item_id)
        self.assertTrue(attempt.input_hash)

        published = ProductPublished.objects.get()
        self.assertEqual(published.origin, "derived")
        self.assertEqual(published.visibility, Collection.Visibility.PRIVATE)
        self.assertEqual(published.produced_item_id, result.item_id)
        self.assertEqual(published.caused_by_id, attempt.pk)
        self.assertEqual({attempt.correlation_id, published.correlation_id}, {ctx.correlation_id})
        self.assertEqual({attempt.organisation_id, published.organisation_id}, {self.organisation.pk})

    def test_its_summary_names_the_product_and_the_unit_in_words(self):
        from georiva.processing import products

        with event_context(organisation_id=self.organisation.pk):
            self.run_unit(origin=self.engine_type)
        summary = DerivationAttemptFinished.objects.get().summary()
        self.assertTrue(summary.startswith(f"{self.product.name} · {products.unit_title(self.product, self.unit)}"))
        self.assertIn("attempt 1: Completed", summary)
        self.assertNotIn(self.engine_type, summary)
        self.assertNotIn(self.product.published_digest[:8], summary)

    def test_each_outcome_yields_one_event(self):
        with event_context():
            self.run_unit()  # completed
            self.run_unit()  # inputs unchanged → skipped
            Asset.objects.filter(item=self.items[0]).update(checksum="corrected")
            with self.failing("transform exploded"), self.assertRaises(RuntimeError):
                self.run_unit()  # an input changed, and its compute fails
            Item.objects.filter(pk__in=[item.pk for item in self.items]).delete()
            self.run_unit()  # its inputs gone → the produced item is retracted (ADR 0041)
            self.run_unit()  # still not ready, nothing left to retract

        outcomes = list(DerivationAttemptFinished.objects.order_by("occurred_at").values_list("outcome", flat=True))
        self.assertEqual(outcomes, ["completed", "skipped", "failed", "retracted", "not_ready"])

    def test_a_retry_writes_a_second_event_and_leaves_the_first_untouched(self):
        with event_context():
            with self.failing("transform exploded"), self.assertRaises(RuntimeError):
                self.run_unit()
            first = DerivationAttemptFinished.objects.get()
            self.run_unit(reason="celery_retry")

        first.refresh_from_db()
        self.assertEqual((first.outcome, first.attempt_number, first.error), ("failed", 1, "transform exploded"))
        second = DerivationAttemptFinished.objects.exclude(pk=first.pk).get()
        self.assertEqual((second.outcome, second.attempt_number, second.retry_reason), ("completed", 2, "celery_retry"))
        self.assertEqual(DerivationRun.objects.get().attempts, 2)  # the row still holds only the latest

    def test_a_worker_refused_the_lock_writes_no_event(self):
        DerivationRun.acquire(
            engine_type=self.engine_type,
            digest=self.product.published_digest,
            unit_key=self.unit,
            unit_hash=unit_hash(self.unit),
        )
        with event_context():
            result = self.run_unit()

        self.assertEqual(result.status, "locked")
        self.assertFalse(DerivationAttemptFinished.objects.exists())

    def test_the_attempt_takes_the_correlation_of_what_triggered_it(self):
        from georiva.processing.tasks import run_unit_task

        trigger = uuid.uuid4()
        headers = context_to_headers(
            new_context(actor="system:bucket", organisation_id=self.organisation.pk, caused_by=trigger)
        )
        run_unit_task.apply(kwargs={"engine_type": self.engine_type, "unit": self.unit}, headers=headers)

        attempt = DerivationAttemptFinished.objects.get()
        self.assertEqual(attempt.correlation_id, uuid.UUID(headers["georiva_correlation_id"]))
        self.assertEqual(attempt.caused_by_id, trigger)
        self.assertEqual(attempt.actor, "system:bucket")
        self.assertEqual(attempt.organisation_id, self.organisation.pk)

    def test_unit_completed_fires_after_commit_carrying_the_event_and_continues_the_chain(self):
        from georiva.processing.tasks import run_unit_task

        received, downstream = [], []
        receiver = lambda sender, item, event=None, **kw: received.append(event)  # noqa: E731
        unit_completed.connect(receiver, dispatch_uid="attempt-test")
        self.addCleanup(unit_completed.disconnect, dispatch_uid="attempt-test")

        with (
            event_context(organisation_id=self.organisation.pk) as ctx,
            self.captureOnCommitCallbacks(execute=False) as callbacks,
        ):
            run_unit_task.apply(kwargs={"engine_type": self.engine_type, "unit": self.unit})
            self.assertEqual(received, [])  # not yet: waiting for the commit

        # What it made is an arrival: the products reading it run, caused by the attempt. Outside a
        # test the commit comes inside the task, under its context.
        with (
            use_context(ctx),
            patch(
                "georiva.processing.products.arrivals.on_published",
                side_effect=lambda collection, items, **kw: downstream.append(current_context()) or 0,
            ),
        ):
            for callback in callbacks:
                callback()
        attempt = DerivationAttemptFinished.objects.get()
        self.assertEqual(received, [attempt])
        self.assertEqual(downstream[0].caused_by, attempt.pk)
        self.assertEqual(downstream[0].correlation_id, ctx.correlation_id)

    def test_a_task_for_a_product_no_longer_live_runs_nothing(self):
        from georiva.processing import products
        from georiva.processing.tasks import run_unit_task

        products.pause(self.product)
        with event_context(organisation_id=self.organisation.pk):
            run_unit_task.apply(kwargs={"engine_type": self.engine_type, "unit": self.unit})

        self.assertFalse(DerivationRun.objects.exists())
        self.assertFalse(Asset.objects.filter(item__collection__derived_by=self.engine_type).exists())

    def test_the_engine_imports_nothing_from_the_feed_layer_or_organisations(self):
        source = (Path(__file__).resolve().parents[1] / "engine.py").read_text()
        self.assertIsNone(re.search(r"^\s*(from|import)\s+georiva\.(sources|organisations)\b", source, re.M))


class ProductContextTests(LiveMeanTemperature):
    """Running a product resolves its organisation; the acting user is kept."""

    def test_an_operators_rerun_keeps_the_user_and_takes_the_products_organisation(self):
        with event_context(actor="user:5") as outer, ensure_product_context(self.product):
            inner = current_context()

        self.assertEqual(inner.actor, "user:5")
        self.assertEqual(inner.correlation_id, outer.correlation_id)
        self.assertEqual(inner.organisation_id, self.organisation.pk)
