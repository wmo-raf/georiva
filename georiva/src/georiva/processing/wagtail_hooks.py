from django.urls import path
from wagtail import hooks


@hooks.register("register_admin_urls")
def register_lineage_urls():
    from .lineage_views import attempt_inputs

    return [path("derivations/attempts/<uuid:event_id>/inputs/", attempt_inputs, name="derivation_attempt_inputs")]


@hooks.register("register_admin_urls")
def register_product_urls():
    """Derived products (ADR 0066 §21): the listing, the wizard, a product's page and its Settings."""
    from .views import listing, preview, product_page, settings, suggested, wizard

    return [
        path("derived-products/", listing.products_list, name="products_list"),
        path("derived-products/results/", listing.products_list_results, name="products_list_results"),
        path("derived-products/new/", wizard.new, name="products_new"),
        path("derived-products/new/steps/add/", wizard.add_step, name="products_wizard_steps_add"),
        path("derived-products/new/<slug:step>/", wizard.step, name="products_wizard"),
        path("derived-products/<int:pk>/", product_page.overview, name="products_page"),
        path("derived-products/<int:pk>/workflow/", product_page.workflow, name="products_workflow"),
        path("derived-products/<int:pk>/inputs-outputs/", product_page.neighbours, name="products_neighbours"),
        path("derived-products/<int:pk>/runs/", product_page.runs, name="products_runs"),
        path("derived-products/<int:pk>/publish/", product_page.publish, name="products_publish"),
        path("derived-products/<int:pk>/pause/", product_page.pause, name="products_pause"),
        path("derived-products/<int:pk>/resume/", product_page.resume, name="products_resume"),
        path("derived-products/<int:pk>/discard-draft/", product_page.discard, name="products_discard"),
        path("derived-products/<int:pk>/delete/", product_page.delete, name="products_delete"),
        path("derived-products/<int:pk>/workflow/preview/", preview.preview, name="products_preview"),
        path(
            "derived-products/<int:pk>/workflow/preview/<str:key>/state/",
            preview.preview_state,
            name="products_preview_state",
        ),
        path(
            "derived-products/<int:pk>/workflow/preview/<str:key>.png",
            preview.preview_image,
            name="products_preview_image",
        ),
        path(
            "derived-products/<int:pk>/workflow/preview/<str:key>.geojson",
            preview.preview_areas,
            name="products_preview_areas",
        ),
        path("derived-products/<int:pk>/settings/", settings.home, name="products_settings"),
        path("derived-products/<int:pk>/settings/steps/add/", settings.add_step, name="products_steps_add"),
        path("derived-products/<int:pk>/settings/<slug:slug>/", settings.step, name="products_settings_step"),
        # A feed's Derived products tab (ADR 0066 §22), for each kind of feed.
        path("data-feeds/<int:pk>/derived-products/", suggested.feed_tab, name="feed_derived_products"),
        path("push-feeds/<int:pk>/derived-products/", suggested.push_feed_tab, name="push_feed_derived_products"),
    ]


@hooks.register("register_permissions")
def register_product_permissions():
    """View, add and change; publish and pause; delete; see a workflow's JSON (ADR 0066 §26)."""
    from django.contrib.auth.models import Permission

    return Permission.objects.filter(
        content_type__app_label="georivaprocessing",
        content_type__model="derivedproduct",
        codename__in=[
            "view_derivedproduct",
            "add_derivedproduct",
            "change_derivedproduct",
            "publish_derivedproduct",
            "delete_derivedproduct",
            "view_json_derivedproduct",
        ],
    )
