"""Shared fixtures for tests that need styled variables.

The same two-style arrangement — a default and a non-default alternate whose
colormaps open on tellably different colors — recurs across every surface
that serves styling: the machine plane, STAC, EDR and the dataset pages. One
helper, in the pattern of ``organisations.testing``, so the arrangement
cannot drift between the suites guarding those surfaces.
"""

#: An alternate palette whose 256-entry colormap opens on a color no other
#: fixture here uses — tests tell styles apart by that first entry.
ANALYST_STOPS = [{"value": 0.0, "color": "#0000ff"}, {"value": 50.0, "color": "#00ff00"}]


def make_style(variable, slug="official", *, is_default=True, stops=None):
    """A named ``VariableStyle`` on ``variable``; black→red stops by default."""
    from georiva.core.models import VariableStyle

    return VariableStyle.objects.create(
        variable=variable,
        name=slug.title(),
        slug=slug,
        is_default=is_default,
        stops=stops or [{"value": 0.0, "color": "#000000"}, {"value": 50.0, "color": "#ff0000"}],
    )


def sign_in_member(client, *codenames, username="member", slug=None):
    """Sign ``client`` in as a member of ``slug`` holding exactly these permissions.

    ``codenames`` are permissions of core's models (``"change_collection"``);
    the member can also enter the admin and holds nothing else — joining an
    organisation puts a user in Data Managers, which this takes away again, so a
    test says which permissions its user has. The client still has to be dialled
    to the organisation (``dial_org``). Returns the user.
    """
    from django.contrib.auth import get_user_model
    from django.contrib.auth.models import Permission

    from georiva.organisations.testing import DEFAULT_TEST_ORG_SLUG, join_org

    user = get_user_model().objects.create_user(username, f"{username}@example.com", "pw")
    join_org(user, slug or DEFAULT_TEST_ORG_SLUG)
    user.groups.clear()
    user.user_permissions.set(
        [
            Permission.objects.get(content_type__app_label="wagtailadmin", codename="access_admin"),
            *Permission.objects.filter(content_type__app_label="georivacore", codename__in=codenames),
        ]
    )
    client.force_login(user)
    return user
