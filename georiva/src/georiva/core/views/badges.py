"""Badges: the small facts an admin row reads beside a name, a slug, a format, a
visibility, a cadence. One vocabulary for every listing that shows them, the
Catalogs tree and the Feeds listing among them.

Drawn by ``core/badges/_badges.html`` and styled by ``core/css/badges.css``.
"""

from dataclasses import dataclass

#: How a badge is drawn (``gr-badge--*``): a pill with an outline, a filled pill, bare text, or a
#: dashed pill for what is set aside.
OUTLINE, FILLED, PLAIN, DASHED = "outline", "filled", "plain", "dashed"


@dataclass
class Badge:
    text: str
    style: str = OUTLINE
    #: A slug is read as code.
    code: bool = False
    #: A Wagtail icon drawn before the text.
    icon: str | None = None
    #: Where the badge leads; None when it is plain text.
    url: str | None = None
    #: What the badge says on hover.
    title: str = ""
