"""The admin's pages API, narrowed to the host organisation's tree.

The sidebar and the page editor call it at ``/admin/api/main/pages/``. It lists
this organisation's pages, and its actions (delete, publish, move, copy…) take
their page from this tree and leave it there, whatever other trees the user's
page permissions cover.

It is a viewset registered on a router, so it is replaced where it is registered,
through the ``construct_admin_api`` hook, rather than claimed by URL.
"""

from django.db.models import Q
from django.http import Http404
from wagtail.admin.api.views import PagesAdminAPIViewSet
from wagtail.models import Page

from .pages import org_root_page, page_is_in_org_tree

#: Where a moved page may land *inside* its target. Every other position, and no
#: position at all, puts it beside the target instead.
CHILD_POSITIONS = frozenset({"first-child", "last-child"})

#: The actions that add a page, beside the original unless told where.
CREATING_ACTIONS = frozenset({"copy", "create_alias", "copy_for_translation"})


class OrgScopedPagesAdminAPIViewSet(PagesAdminAPIViewSet):
    def get_base_queryset(self):
        """This organisation's pages, and the tree's root node.

        The root node is nobody's page. The sidebar of a user who may enter
        several trees starts from it, so it has to be nameable as a parent;
        ``get_queryset`` leaves it out of everything that is served.
        """
        root = org_root_page(self.request)
        return super().get_base_queryset().filter(Q(path__startswith=root.path) | Q(depth=1))

    def action_view(self, request, pk, action_name):
        self._require_landing_in_the_tree(self.get_object(), action_name)
        return super().action_view(request, pk, action_name)

    def _require_landing_in_the_tree(self, page, action_name):
        """404 if the action would put a page outside this organisation's tree."""
        action_class = self.actions.get(action_name)
        if action_class is None:
            return  # the caller 404s it
        action = action_class(self, self.request).serializer(data=self.request.data)
        if not action.is_valid():
            return  # the caller says what is missing
        root = org_root_page(self.request)
        data = action.validated_data

        # Any page id an action takes, so that one a future Wagtail adds is checked too.
        # A zero is read as "not told where", as Wagtail reads it.
        named = {value for name, value in data.items() if name.endswith("page_id") and value}
        for path, depth in Page.objects.filter(pk__in=named).values_list("path", "depth"):
            if not page_is_in_org_tree(root, path, depth):
                raise Http404("The destination is not in this organisation's tree.")

        # The siblings of the organisation's root are other organisations' roots.
        if action_name == "move":
            beside_root = root.pk in named and data.get("position") not in CHILD_POSITIONS
        else:
            beside_root = action_name in CREATING_ACTIONS and page.pk == root.pk and not named
        if beside_root:
            raise Http404("A page beside this organisation's root would be outside its tree.")

        if action_name == "copy_for_translation":
            self._require_translation_in_the_tree(root, page, data)

    @staticmethod
    def _require_translation_in_the_tree(root, page, data):
        """404 if the translation of ``page`` would land outside ``root``'s tree.

        It lands under its parent's translation. With ``copy_parents`` a parent that
        has none is given one, under that of *its* parent, and so on upwards.
        """
        for ancestor in page.get_ancestors().filter(path__startswith=root.path).reverse():
            translated = Page.objects.filter(
                translation_key=ancestor.translation_key, locale__language_code=data["locale"]
            ).first()
            if translated is not None:
                if not page_is_in_org_tree(root, translated.path, translated.depth):
                    raise Http404("The parent's translation is not in this organisation's tree.")
                return
            if not data["copy_parents"]:
                return  # the caller says the parent is not translated
        raise Http404("A translation of this organisation's root would be outside its tree.")
