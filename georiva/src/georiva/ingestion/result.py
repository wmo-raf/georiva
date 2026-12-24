import logging
from dataclasses import dataclass, field
from datetime import datetime

logger = logging.getLogger(__name__)


class LockLost(Exception):
    """The file is no longer this worker's: another took its lock over, or its row was ended.

    Whoever holds the file now records how it ends; this worker stops and touches neither
    the row nor the source file.
    """


# =============================================================================
# Result Container
# =============================================================================


@dataclass
class IngestionResult:
    """
    Captures the outcome of processing a single incoming file.

    Tracks what was created, what failed, and metadata about the
    clipping step. ``success`` means the *whole* file was ingested; a file
    of which something was lost is ``incomplete``, and ``partial`` when some
    of it was written. Only a success lets the source file go.
    """

    origin_file: str
    origin_bucket: str
    catalog_slug: str
    collection_slug: str
    success: bool
    timestamp: datetime
    items_created: list = field(default_factory=list)
    assets_created: list = field(default_factory=list)
    errors: list = field(default_factory=list)

    # Clipping metadata — populated if catalog has a boundary configured
    clipped: bool = False
    clip_boundary: str = ""
    original_size: tuple = None
    clipped_size: tuple = None

    # Processing summary — populated after the ingestion loop completes
    variables_discovered: int | None = None
    valid_time_start: datetime | None = None
    valid_time_end: datetime | None = None
    timestep_count: int | None = None

    # The valid times each Variable was written at, by its pk (``WrittenVariable``).
    written: dict[int, set[datetime]] = field(default_factory=dict)

    # Which write of the file was read (Bucket.version_of), None when nothing was stored
    read_version: str | None = None

    # SHA-256 of the file as read, for one from the sources bucket (``FileIngestion.read_digest``).
    read_digest: str = ""

    # Turned away rather than broken: retrying the same file with the same feed
    # settings cannot succeed (ADR 0056). Recorded as ``refused``, never retried by the Sweep.
    refused: bool = False

    # Something the file should have given is missing: a timestep, a variable of one, or a
    # whole collection. Set where the loss is recorded (``add_loss``), never read off the words of an error.
    incomplete: bool = False

    # What the file does not hold of what its collections ask for: a variable, or one at some
    # steps. Not a loss (#1074), and told to the operator all the same.
    not_held: list = field(default_factory=list)

    # Stopped by an operator between timesteps: what was written stays, the file is kept.
    cancelled: bool = False

    def note_written(self, assets, valid_time: datetime):
        """Note which Variables were written at ``valid_time``."""
        for asset in assets:
            self.written.setdefault(asset.variable_id, set()).add(valid_time)

    def add_error(self, msg: str):
        self.errors.append(msg)
        logger.error(msg)

    def add_loss(self, msg: str):
        """Record an error that lost part of the file, so its ingestion is incomplete."""
        self.incomplete = True
        self.add_error(msg)

    def add_not_held(self, msg: str):
        """Note something asked of the file that it does not hold, which loses nothing."""
        self.not_held.append(msg)
        logger.info("Not in the file: %s", msg)

    @property
    def partial(self) -> bool:
        """Some of the file was written and some was lost."""
        return not self.success and bool(self.items_created)

    @property
    def size_reduction_percent(self) -> float | None:
        """Storage reduction achieved by clipping, as a percentage."""
        if self.original_size and self.clipped_size:
            original_pixels = self.original_size[0] * self.original_size[1]
            clipped_pixels = self.clipped_size[0] * self.clipped_size[1]
            return 100 * (1 - clipped_pixels / original_pixels)
        return None
