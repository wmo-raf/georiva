"""
Engine-side signals (ADR-0020).

``unit_completed`` fires after a DerivationRun completes and its produced
Published item is registered, on commit. ``products.on_unit_completed`` listens:
what a product made is an arrival for the products reading it, and wakes their
parked ``not_ready`` units.

Kwargs sent: ``item`` (the produced core Item), ``recipe_type`` (the product's
engine type), ``event`` (the attempt that made it).
"""

import django.dispatch

unit_completed = django.dispatch.Signal()
