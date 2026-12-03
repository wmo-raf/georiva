"""The Data access page: where an organisation decides who takes its files (ADR 0057 §9).

One page, several tabs, each its own URL under ``data-access/``. :data:`TABS`
names them in order; a later tab (Data users, Groups, All grants, Download log)
adds its entry there and a view rendering ``downloads/data_access/base.html``.

Every member opens it; only an org admin (or the instance admin) changes
anything on it. Every view resolves nodes through :class:`DatasetTree`, which
holds only the organisation serving the request, so another organisation's node
is simply not found.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from urllib.parse import urlencode

from django.contrib import messages
from django.contrib.auth import get_user_model
from django.contrib.auth.forms import SetPasswordForm
from django.core.exceptions import ValidationError
from django.core.paginator import Paginator
from django.db import transaction
from django.db.models import Count, OuterRef, Subquery
from django.db.models.functions import Coalesce
from django.http import Http404, HttpResponseForbidden, JsonResponse
from django.middleware.csrf import get_token
from django.shortcuts import redirect, render
from django.template.loader import render_to_string
from django.urls import reverse
from django.utils.http import url_has_allowed_host_and_scheme
from django.utils.translation import gettext as _
from django.utils.translation import gettext_lazy
from django.views.decorators.http import require_GET, require_POST

from georiva.accounts.models import ApiKey
from georiva.core.models import DownloadAccess
from georiva.organisations.access import (
    get_org_object_or_404,
    is_org_admin,
    require_active_org,
    require_org_member,
    resolve_org_role,
)
from georiva.organisations.ownership import scope_rows

from . import granting
from .access import effective_download_access
from .datasets import (
    CATALOG,
    COLLECTION,
    INHERIT,
    KIND_LABELS,
    VARIABLE,
    DatasetTree,
    InvalidChange,
    choices_for,
    grants_reaching,
    kind_of,
    ref_of,
    shown,
)
from .forms import AccessGroupForm, DataUserForm, GrantForm
from .models import RECENT_DAYS, AccessGroup, DownloadGrant, DownloadLog, recent_downloads


@dataclass(frozen=True)
class Tab:
    key: str
    label: str
    url_name: str


TABS = [
    Tab("datasets", gettext_lazy("Datasets"), "data_access"),
    Tab("users", gettext_lazy("Data users"), "data_access_users"),
    Tab("groups", gettext_lazy("Access groups"), "data_access_groups"),
    Tab("grants", gettext_lazy("All grants"), "data_access_grants"),
    Tab("log", gettext_lazy("Download log"), "data_access_log"),
]

SETTING_LABELS = {
    INHERIT: gettext_lazy("Inherit"),
    DownloadAccess.OPEN.value: DownloadAccess.OPEN.label,
    DownloadAccess.RESTRICTED.value: DownloadAccess.RESTRICTED.label,
}


def tab_context(request, active: str, label: str) -> dict:
    """What every tab's template needs: the breadcrumb trail, the tab strip, the role."""
    organisation = require_active_org(request)
    return {
        "breadcrumbs_items": [
            {"url": reverse("wagtailadmin_home"), "label": _("Home")},
            {"url": reverse("data_access"), "label": _("Data access")},
            {"url": None, "label": label},
        ],
        "header_title": _("Data access — %s") % label,
        "header_icon": "lock",
        "organisation": organisation,
        "tabs": [{"label": tab.label, "url": reverse(tab.url_name), "active": tab.key == active} for tab in TABS],
        "can_change": is_org_admin(request),
    }


# -- Datasets tab ------------------------------------------------------------


def _initial_node(request) -> dict | None:
    """The node ``?node=<kind>:<pk>`` names, to select on load: the Access tab's link lands here.

    ``path`` lists the refs to expand to reach it. A ref this organisation has no
    node for selects nothing.
    """
    ref = request.GET.get("node")
    if not ref:
        return None
    tree = DatasetTree.for_request(request)
    node = tree.get(ref)
    if node is None:
        return None
    return {
        "ref": ref_of(node),
        "detailUrl": reverse(f"data_access_{kind_of(node)}", args=[node.pk]),
        "path": [ref_of(ancestor) for ancestor in tree.ancestors(node)],
    }


@require_GET
def datasets(request):
    require_org_member(request)
    context = tab_context(request, "datasets", _("Datasets"))
    context["access_groups"] = scope_rows(request, AccessGroup.objects.all())
    context["data_access_config"] = {
        "initialNode": _initial_node(request),
        "nodesUrl": reverse("data_access_nodes"),
        "setUrl": reverse("data_access_set"),
        "grantUrl": reverse("data_access_grant"),
        "findUserUrl": reverse("data_access_find_user"),
        "canChange": context["can_change"],
        "csrfToken": get_token(request),
        "settingLabels": {key: str(label) for key, label in SETTING_LABELS.items()},
        "kindLabels": {key: str(label) for key, label in KIND_LABELS.items()},
        "text": {
            "selected": _("%(count)s selected"),
            "restricted": _("Restricted"),
            "setHere": _("Restricted — set here"),
            "inheritedFrom": _("Restricted — inherited from %(name)s"),
            "openHere": _("Open — set here, whatever is above it"),
            "grantsOne": _("1 grant set here"),
            "grantsMany": _("%(count)s grants set here"),
            "failed": _("That change could not be saved."),
            "found": _("Account found: %(email)s. The grant goes to it."),
            "notFound": _("No account has that email. Create a data user for them below."),
            "grantTo": _("Grant access to %(names)s"),
        },
    }
    return render(request, "downloads/data_access/datasets.html", context)


def live_grant_counts(nodes) -> dict[str, int]:
    """How many live grants are set on each of ``nodes`` itself, by ref; one query per kind.

    Inherited grants are counted only where they are set, so a parent and its
    children never show the same grant twice.
    """
    counts = {ref_of(node): 0 for node in nodes}
    by_kind: dict[str, list[int]] = {}
    for node in nodes:
        by_kind.setdefault(kind_of(node), []).append(node.pk)
    for kind, pks in by_kind.items():
        rows = (
            DownloadGrant.objects.live()
            .filter(**{f"{kind}__in": pks})
            .values(kind)
            .annotate(n=Count("pk"))
            .values_list(kind, "n")
        )
        for pk, n in rows:
            counts[f"{kind}:{pk}"] = n
    return counts


def node_json(tree: DatasetTree, node, *, with_path: bool = False, grants: int | None = None) -> dict:
    """A node as the tree draws it: its own setting, its effective lock and the live grants set on it."""
    effective = effective_download_access(node)
    kind = kind_of(node)
    data = {
        "ref": ref_of(node),
        "kind": kind,
        "name": node.name,
        "own": node.download_access or None,
        "effective": effective.setting.value,
        "restricted": effective.is_restricted,
        "source": ref_of(effective.source) if effective.source is not None else None,
        "source_name": effective.source.name if effective.source is not None else None,
        "grants": live_grant_counts([node])[ref_of(node)] if grants is None else grants,
        "detail_url": reverse(f"data_access_{kind}", args=[node.pk]),
        "children_url": None,
        "choices": list(choices_for(node)),
    }
    if kind != VARIABLE and tree.children(node):
        data["children_url"] = reverse(f"data_access_{kind}_children", args=[node.pk])
    if with_path:
        data["path"] = [ancestor.name for ancestor in tree.ancestors(node)]
    return data


def nodes_json(tree: DatasetTree, nodes, *, with_path: bool = False) -> list[dict]:
    """:func:`node_json` for a list, counting grants for all of it at once."""
    nodes = list(nodes)
    counts = live_grant_counts(nodes)
    return [node_json(tree, node, with_path=with_path, grants=counts[ref_of(node)]) for node in nodes]


@require_GET
def dataset_nodes(request):
    """The tree's top level (its catalogs), or a flat list of matches when searching or filtering."""
    require_org_member(request)
    tree = DatasetTree.for_request(request)
    query = request.GET.get("q", "")
    restricted_only = request.GET.get("restricted") in ("1", "true", "on")
    if query.strip() or restricted_only:
        nodes = tree.search(query, restricted_only=restricted_only)
        return JsonResponse({"nodes": nodes_json(tree, nodes, with_path=True), "flat": True})
    return JsonResponse({"nodes": nodes_json(tree, tree.catalogs), "flat": False})


def _children(request, kind, pk):
    require_org_member(request)
    tree = DatasetTree.for_request(request)
    node = tree.node(kind, pk)
    if node is None:
        raise Http404("No such node in this organisation.")
    return JsonResponse({"nodes": nodes_json(tree, tree.children(node))})


@require_GET
def catalog_children(request, catalog_pk):
    return _children(request, CATALOG, catalog_pk)


@require_GET
def collection_children(request, collection_pk):
    return _children(request, COLLECTION, collection_pk)


def _detail(request, kind, pk):
    """The detail pane for one node: its setting control, effective setting and file count."""
    require_org_member(request)
    tree = DatasetTree.for_request(request)
    node = tree.node(kind, pk)
    if node is None:
        raise Http404("No such node in this organisation.")
    effective = effective_download_access(node)
    source = effective.source
    return render(
        request,
        "downloads/data_access/_node_detail.html",
        {
            "node": node,
            "ref": ref_of(node),
            "kind_label": KIND_LABELS[kind],
            "path": tree.ancestors(node),
            "own": node.download_access or INHERIT,
            "choices": [(choice, SETTING_LABELS[choice]) for choice in choices_for(node)],
            "effective": effective,
            "source_is_self": source is node,
            "source": source,
            "source_kind_label": KIND_LABELS[kind_of(source)] if source is not None else "",
            "file_count": tree.file_count(node),
            "grants": grants_reaching(node),
            "recent_downloads": recent_downloads(node),
            "recent_days": RECENT_DAYS,
            "log_url": log_url_for(node),
            "can_change": is_org_admin(request),
        },
    )


def log_url_for(node) -> str:
    """The Download log tab, narrowed to ``node``'s collection when it has one."""
    collection = node.collection if kind_of(node) == VARIABLE else node
    if kind_of(collection) != COLLECTION:
        return reverse("data_access_log")
    return f"{reverse('data_access_log')}?{urlencode({'collection': f'{collection.catalog.slug}/{collection.slug}'})}"


@require_GET
def catalog_detail(request, catalog_pk):
    return _detail(request, CATALOG, catalog_pk)


@require_GET
def collection_detail(request, collection_pk):
    return _detail(request, COLLECTION, collection_pk)


@require_GET
def variable_detail(request, variable_pk):
    return _detail(request, VARIABLE, variable_pk)


@require_POST
def set_access(request):
    """Set one node, or several, to Open, Restricted or Inherit.

    Nothing becomes Restricted unconfirmed: when the change would newly restrict
    anything and the post does not carry ``confirmed``, nothing is saved and the
    answer is a 409 carrying the confirmation to show (file counts, the links
    that stop working, the grants already in place).
    """
    if not is_org_admin(request):
        return _only_admins(_("Only organisation admins can change download access."))
    tree = DatasetTree.for_request(request)
    try:
        change = tree.propose(request.POST.getlist("nodes"), request.POST.get("setting", ""))
    except LookupError:
        raise Http404("No such node in this organisation.") from None
    except InvalidChange as e:
        return JsonResponse({"error": str(e)}, status=400)

    if change.restricts_anything and request.POST.get("confirmed") != "1":
        html = render_to_string(
            "downloads/data_access/_confirm_restrict.html",
            {
                "rows": [{**row, "kind_label": KIND_LABELS[row["kind"]]} for row in change.summary()],
                "setting_label": SETTING_LABELS[change.setting],
            },
            request=request,
        )
        return JsonResponse({"confirm": html}, status=409)

    try:
        changed = change.save()
    except ValidationError as refused:
        # Measured in propose(); this is a concurrent change that grew the policy since.
        return _invalid(" ".join(refused.messages))
    return JsonResponse({"changed": changed, "nodes": nodes_json(tree, change.nodes)})


def _only_admins(message):
    # Answered here rather than raised: the admin turns a raised
    # PermissionDenied into a redirect, which a script cannot tell from success.
    return JsonResponse({"error": message}, status=403)


# -- Granting ------------------------------------------------------------------


@require_POST
def grant_access(request):
    """Grant one person, or one Access group, access to one node or several (ADR 0057 §2, §4)."""
    if not is_org_admin(request):
        return _only_admins(_("Only organisation admins can grant access."))
    organisation = require_active_org(request)
    tree = DatasetTree.for_request(request)
    nodes = []
    for ref in dict.fromkeys(request.POST.getlist("nodes")):
        node = tree.get(ref)
        if node is None:
            raise Http404("No such node in this organisation.")
        nodes.append(node)
    if not nodes:
        return _invalid(_("Select at least one catalog, collection or variable."))

    form = GrantForm(request.POST, organisation=organisation)
    if not form.is_valid():
        return _invalid(form)
    group = form.cleaned_data["group"]
    if group is not None:
        try:
            grants = granting.grant(nodes, group, ends_at=form.ends_at, created_by=request.user, **form.window)
        except granting.RepeatedGrant as repeated:
            return _invalid(" ".join(repeated.messages))
        return JsonResponse({"granted": [grant.pk for grant in grants], "group": group.name})

    user = granting.find_account(form.cleaned_data["email"])
    if user is not None and resolve_org_role(organisation, user) is not None:
        return _invalid(_("%s is a member of this organisation and already downloads everything.") % user.email)

    with transaction.atomic():
        if user is None:
            if request.POST.get("create") != "1":
                return JsonResponse(
                    {"error": _("No account has that email. Create a data user for them."), "no_account": True},
                    status=400,
                )
            person = DataUserForm(request.POST, organisation=organisation, created_by=request.user)
            if not person.is_valid():
                return _invalid(person)
            user = person.save()
        try:
            grants = granting.grant(nodes, user, ends_at=form.ends_at, created_by=request.user, **form.window)
        except granting.RepeatedGrant as repeated:
            # Only an existing account can hold one, so no data user was just created.
            return _invalid(" ".join(repeated.messages))
    return JsonResponse({"granted": [grant.pk for grant in grants], "user": user.email})


@require_GET
def find_user(request):
    """Whether one exact email has an account: ``found`` and that email, or ``found: false`` and nothing else.

    No partial matches and no other details, so an admin cannot browse or
    search another organisation's people (ADR 0057 §4).
    """
    if not is_org_admin(request):
        return _only_admins(_("Only organisation admins can grant access."))
    user = granting.find_account(request.GET.get("email", ""))
    if user is None:
        return JsonResponse({"found": False})
    return JsonResponse({"found": True, "email": user.email})


@require_POST
def revoke_grant(request, grant_pk):
    """Revoke one of this organisation's grants. Takes effect on the grantee's next download."""
    if not is_org_admin(request):
        return _only_admins(_("Only organisation admins can revoke access."))
    grant = get_org_object_or_404(request, DownloadGrant, pk=grant_pk)
    grant.delete()
    if request.headers.get("Accept", "").startswith("application/json"):
        return JsonResponse({"revoked": grant_pk})
    messages.success(request, _("Grant revoked."))
    return redirect(_safe_next(request) or reverse("data_access_grants"))


def _safe_next(request):
    target = request.POST.get("next", "")
    if target and url_has_allowed_host_and_scheme(target, allowed_hosts={request.get_host()}):
        return target
    return None


def _invalid(problem):
    """A 400 naming what is wrong: a message, or a form's errors."""
    if isinstance(problem, str):
        return JsonResponse({"error": problem}, status=400)
    problems = [str(m) for errors in problem.errors.values() for m in errors]
    return JsonResponse({"error": " ".join(problems), "errors": problem.errors}, status=400)


# -- Data users tab ------------------------------------------------------------


def _data_user_or_404(request, user_pk):
    """One of the people this organisation looks after; anyone else is not found here."""
    organisation = require_active_org(request)
    user = granting.data_users(organisation).filter(pk=user_pk).first()
    if user is None:
        raise Http404("No such data user in this organisation.")
    return user


@require_GET
def data_users(request):
    require_org_member(request)
    context = tab_context(request, "users", _("Data users"))
    organisation = context["organisation"]
    people = granting.data_users(organisation)
    live = DownloadGrant.objects.filter(organisation=organisation).live()
    context["people"] = [{"user": person, "grants": live.granted_to(person).count()} for person in people]
    return render(request, "downloads/data_access/data_users.html", context)


def data_user_add(request):
    require_org_member(request)
    if not is_org_admin(request):
        return HttpResponseForbidden(_("Only organisation admins can create data users."))
    organisation = require_active_org(request)
    form = DataUserForm(request.POST or None, organisation=organisation, created_by=request.user)
    if request.method == "POST" and form.is_valid():
        user = form.save()
        messages.success(
            request,
            _("%(email)s can now sign in with the password you set. Grant them access from Datasets.")
            % {"email": user.email},
        )
        return redirect("data_access_user", user.pk)
    context = tab_context(request, "users", _("Create a data user"))
    context["form"] = form
    context["cancel_url"] = reverse("data_access_users")
    return render(request, "downloads/data_access/data_user_form.html", context)


@require_GET
def data_user(request, user_pk):
    """Everything one person has been granted across this organisation's data."""
    require_org_member(request)
    person = _data_user_or_404(request, user_pk)
    context = tab_context(request, "users", person.email)
    organisation = context["organisation"]
    context["person"] = person
    context["grants"] = shown(DownloadGrant.objects.filter(organisation=organisation).granted_to(person))
    context["access_groups"] = AccessGroup.objects.filter(organisation=organisation, members=person)
    looked_after = granting.looks_after(organisation, person)
    context["may_reset_password"] = context["can_change"] and looked_after
    # A member of any organisation keeps their keys to that organisation.
    context["keys"] = ApiKey.objects.filter(user=person).order_by("-created") if looked_after else None
    context["may_revoke_keys"] = context["can_change"] and looked_after
    return render(request, "downloads/data_access/data_user.html", context)


def data_user_key_revoke(request, user_pk, key_pk):
    """Revoke one of a data user's API keys, everywhere, after a confirmation page.

    The key works for every organisation the person has grants from, so this
    cuts all of them off; the person can create a new one on ``/account/``.
    """
    require_org_member(request)
    person = _data_user_or_404(request, user_pk)
    key = ApiKey.objects.filter(user=person, pk=key_pk).first()
    if key is None:
        raise Http404("No such key for this person.")
    if not is_org_admin(request) or not granting.looks_after(require_active_org(request), person):
        return HttpResponseForbidden(_("You cannot revoke this person's keys."))
    if request.method == "POST":
        key.revoke(by=request.user)
        messages.success(request, _("'%(name)s' no longer works anywhere.") % {"name": key.name})
        return redirect("data_access_user", person.pk)
    context = tab_context(request, "users", _("Revoke key — %s") % person.email)
    context["person"] = person
    context["key"] = key
    context["cancel_url"] = reverse("data_access_user", args=[person.pk])
    return render(request, "downloads/data_access/data_user_key_revoke.html", context)


def data_user_password(request, user_pk):
    """Set a data user's password; the admin hands it over (there is no outgoing email, #257)."""
    require_org_member(request)
    person = _data_user_or_404(request, user_pk)
    organisation = require_active_org(request)
    if not is_org_admin(request) or not granting.looks_after(organisation, person):
        return HttpResponseForbidden(_("You cannot set this person's password."))
    form = SetPasswordForm(person, request.POST or None)
    if request.method == "POST" and form.is_valid():
        form.save()
        messages.success(request, _("Password set for %s. Tell them out of band.") % person.email)
        return redirect("data_access_user", person.pk)
    context = tab_context(request, "users", _("Set password — %s") % person.email)
    context["form"] = form
    context["cancel_url"] = reverse("data_access_user", args=[person.pk])
    return render(request, "downloads/data_access/data_user_form.html", context)


# -- Access groups tab -----------------------------------------------------------


def _group_or_404(request, access_group_pk):
    """One of this organisation's Access groups; another's is not found here."""
    return get_org_object_or_404(request, AccessGroup, pk=access_group_pk)


@require_GET
def access_groups(request):
    require_org_member(request)
    context = tab_context(request, "groups", _("Access groups"))
    live = DownloadGrant.objects.live().filter(group=OuterRef("pk")).values("group").annotate(n=Count("pk"))
    context["groups"] = scope_rows(request, AccessGroup.objects.all()).annotate(
        member_count=Count("memberships", distinct=True),
        live_grants=Coalesce(Subquery(live.values("n")), 0),
    )
    return render(request, "downloads/data_access/access_groups.html", context)


def access_group_add(request):
    require_org_member(request)
    if not is_org_admin(request):
        return HttpResponseForbidden(_("Only organisation admins can create access groups."))
    organisation = require_active_org(request)
    form = AccessGroupForm(request.POST or None, organisation=organisation, created_by=request.user)
    if request.method == "POST" and form.is_valid():
        group = form.save()
        messages.success(request, _("Group created. Add people to it, then grant it access from Datasets."))
        return redirect("data_access_group", group.pk)
    context = tab_context(request, "groups", _("Create an access group"))
    context.update({"form": form, "cancel_url": reverse("data_access_groups")})
    return render(request, "downloads/data_access/access_group_form.html", context)


def _group_page(request, group, *, add_form_data=None, add_error=None, creating=False, status=200):
    """The group page: its people, its grants, and (for an admin) adding someone."""
    context = tab_context(request, "groups", group.name)
    context.update(
        {
            "group": group,
            "memberships": group.memberships.select_related("user").order_by("user__email"),
            "grants": shown(group.grants.all()),
            "add_form_data": add_form_data or {},
            "add_error": add_error,
            "creating": creating,
        }
    )
    return render(request, "downloads/data_access/access_group.html", context, status=status)


@require_GET
def access_group(request, access_group_pk):
    require_org_member(request)
    return _group_page(request, _group_or_404(request, access_group_pk))


def access_group_edit(request, access_group_pk):
    require_org_member(request)
    group = _group_or_404(request, access_group_pk)
    if not is_org_admin(request):
        return HttpResponseForbidden(_("Only organisation admins can rename access groups."))
    form = AccessGroupForm(request.POST or None, instance=group)
    if request.method == "POST" and form.is_valid():
        form.save()
        messages.success(request, _("Group renamed."))
        return redirect("data_access_group", group.pk)
    context = tab_context(request, "groups", _("Rename — %s") % group.name)
    context.update({"form": form, "cancel_url": reverse("data_access_group", args=[group.pk])})
    return render(request, "downloads/data_access/access_group_form.html", context)


def access_group_delete(request, access_group_pk):
    """Delete a group, after a confirmation naming the grants that end with it."""
    require_org_member(request)
    group = _group_or_404(request, access_group_pk)
    if not is_org_admin(request):
        return HttpResponseForbidden(_("Only organisation admins can delete access groups."))
    if request.method == "POST":
        name = group.name
        group.delete()
        messages.success(request, _("Group %s deleted; its grants have ended.") % name)
        return redirect("data_access_groups")
    context = tab_context(request, "groups", _("Delete — %s") % group.name)
    context.update(
        {
            "group": group,
            "grant_count": group.grants.count(),
            "member_count": group.memberships.count(),
        }
    )
    return render(request, "downloads/data_access/access_group_delete.html", context)


def access_group_member_add(request, access_group_pk):
    """Add one person to a group by their exact email, or create them as a data user and add them.

    A member of this organisation is not added: they already download everything.
    """
    require_org_member(request)
    group = _group_or_404(request, access_group_pk)
    if not is_org_admin(request):
        return HttpResponseForbidden(_("Only organisation admins can change access groups."))
    if request.method != "POST":
        return redirect("data_access_group", group.pk)

    organisation = require_active_org(request)
    email = request.POST.get("email", "").strip()
    form_data = {"email": email}
    user = granting.find_account(email)
    if user is not None and resolve_org_role(organisation, user) is not None:
        return _group_page(
            request,
            group,
            add_form_data=form_data,
            add_error=_("%s is a member of this organisation and already downloads everything.") % user.email,
        )
    with transaction.atomic():
        if user is None:
            if request.POST.get("create") != "1":
                return _group_page(
                    request,
                    group,
                    add_form_data=form_data,
                    add_error=_("No account has that email. Create a data user for them below."),
                    creating=True,
                )
            person = DataUserForm(request.POST, organisation=organisation, created_by=request.user)
            if not person.is_valid():
                problems = " ".join(str(m) for errors in person.errors.values() for m in errors)
                return _group_page(request, group, add_form_data=form_data, add_error=problems, creating=True)
            user = person.save()
        added = granting.add_to_group(group, user, added_by=request.user)
    if added:
        messages.success(request, _("%(email)s is now in %(group)s.") % {"email": user.email, "group": group.name})
    else:
        messages.info(request, _("%(email)s was already in %(group)s.") % {"email": user.email, "group": group.name})
    return redirect("data_access_group", group.pk)


@require_POST
def access_group_member_remove(request, access_group_pk, user_pk):
    require_org_member(request)
    group = _group_or_404(request, access_group_pk)
    if not is_org_admin(request):
        return HttpResponseForbidden(_("Only organisation admins can change access groups."))
    membership = group.memberships.select_related("user").filter(user_id=user_pk).first()
    if membership is None:
        raise Http404("No such person in this group.")
    granting.remove_from_group(group, membership.user)
    messages.success(
        request, _("%(email)s is no longer in %(group)s.") % {"email": membership.user.email, "group": group.name}
    )
    return redirect("data_access_group", group.pk)


# -- All grants tab ------------------------------------------------------------


@require_GET
def all_grants(request):
    require_org_member(request)
    context = tab_context(request, "grants", _("All grants"))
    context["grants"] = shown(scope_rows(request, DownloadGrant.objects.all()))
    return render(request, "downloads/data_access/all_grants.html", context)


# -- Download log tab --------------------------------------------------------

LOG_PAGE_SIZE = 50


def _date_param(value: str) -> date | None:
    try:
        return date.fromisoformat(value)
    except ValueError:
        return None


@require_GET
def download_log(request):
    """Every download this organisation's gate let through, newest first (ADR 0057 §5).

    Filters, each optional and each ignored when malformed: ``collection``
    (``<catalog slug>/<collection slug>``), ``user`` (a user's pk), and ``from`` /
    ``to`` (dates, inclusive). Rows are filtered on their own slugs, so a row is
    still found after the asset it names is deleted.
    """
    require_org_member(request)
    context = tab_context(request, "log", _("Download log"))
    log = scope_rows(request, DownloadLog.objects.all())

    collection_choices = [
        (f"{catalog}/{collection}", f"{catalog} / {collection}")
        for catalog, collection in log.order_by("catalog_slug", "collection_slug")
        .values_list("catalog_slug", "collection_slug")
        .distinct()
    ]
    user_choices = [
        (user.pk, user.get_username())
        for user in get_user_model().objects.filter(pk__in=log.values("user")).order_by("username")
    ]

    rows = log.select_related("user", "api_key")
    filters = {
        "collection": request.GET.get("collection", ""),
        "user": request.GET.get("user", ""),
        "from": request.GET.get("from", ""),
        "to": request.GET.get("to", ""),
    }
    if "/" in filters["collection"]:
        rows = rows.in_collection(*filters["collection"].split("/", 1))
    if filters["user"].isdigit():
        rows = rows.filter(user_id=int(filters["user"]))
    if start := _date_param(filters["from"]):
        rows = rows.on_or_after(start)
    if end := _date_param(filters["to"]):
        rows = rows.on_or_before(end)

    page = Paginator(rows, LOG_PAGE_SIZE).get_page(request.GET.get("page"))
    query = request.GET.copy()
    query.pop("page", None)
    context.update(
        {
            "rows": page.object_list,
            "page_obj": page,
            "filter_query": query.urlencode(),
            "filters": filters,
            "collection_choices": collection_choices,
            "user_choices": user_choices,
        }
    )
    return render(request, "downloads/data_access/log.html", context)
