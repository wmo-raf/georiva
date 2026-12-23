from django.urls import path
from wagtail import hooks
from wagtail.snippets.models import register_snippet
from wagtail.snippets.views.snippets import SnippetViewSet

from georiva.organisations.scoping import OrgScopedViewSetMixin

from .models import RunIngestion


class RunIngestionViewSet(OrgScopedViewSetMixin, SnippetViewSet):
    model = RunIngestion


register_snippet(RunIngestionViewSet)

# No menu item: the Ingestion Activity page is reached from the Feeds listing's
# header, and acquisition monitoring lives on each feed's dashboard
# (ADR 0019).


@hooks.register("register_admin_urls")
def register_ingestion_urls():
    from .activity_views import ingestion_activity_feed, ingestion_job_cancel
    from .run_views import file_ingestion_detail, file_ingestion_history, run_ingestion_detail, run_ingestion_history
    from .sse_views import ingestion_events_sse

    return [
        path("ingestion/runs/<int:run_ingestion_id>/", run_ingestion_detail, name="run_ingestion_detail"),
        path("ingestion/runs/<int:run_ingestion_id>/history/", run_ingestion_history, name="run_ingestion_history"),
        path(
            "ingestion/files/<int:file_ingestion_id>/history/",
            file_ingestion_history,
            name="file_ingestion_history",
        ),
        path(
            "ingestion/files/<int:file_ingestion_id>/",
            file_ingestion_detail,
            name="file_ingestion_detail",
        ),
        path("ingestion/activity/", ingestion_activity_feed, name="ingestion_activity_feed"),
        path("ingestion/jobs/<int:job_id>/cancel/", ingestion_job_cancel, name="ingestion_job_cancel"),
        path("api/ingestion/events/", ingestion_events_sse, name="ingestion_events_sse"),
    ]


# Push feeds are listed with every other feed on Feeds, in the "Data" menu group registered in
# core/wagtail_hooks.py, not a top-level menu item.


@hooks.register("register_admin_urls")
def register_push_feed_urls():
    from .add_from_sample import push_feed_add_sample, push_feed_add_sample_collections, push_feed_add_sample_scan
    from .push_feed_tabs import push_feed_page, push_feed_senders, push_feed_settings_collections
    from .push_feed_views import (
        delivery_retry,
        georiva_push_download,
        push_feed_add_derived,
        push_feed_delete,
        push_feed_edit,
        push_feed_file_format,
        push_sender_add,
        push_sender_revoke,
        push_sender_rotate,
    )
    from .unit_range import convert_range_view
    from .upload_views import (
        push_feed_complete,
        push_feed_extract_times,
        push_feed_prepare,
        push_feed_sign,
        push_feed_submit,
        push_feed_upload,
    )

    return [
        path("push-feeds/convert-range/", convert_range_view, name="push_feed_convert_range"),
        path("push-feeds/georiva_push.py", georiva_push_download, name="georiva_push_download"),
        path("push-feeds/<int:pk>/edit/", push_feed_edit, name="push_feed_edit"),
        # Its Settings steps of its own (ADR 0061 §2).
        path("push-feeds/<int:pk>/settings/file-format/", push_feed_file_format, name="push_feed_file_format"),
        path("push-feeds/<int:pk>/settings/derived/", push_feed_add_derived, name="push_feed_add_derived"),
        path("push-feeds/<int:pk>/settings/add-from-sample/", push_feed_add_sample, name="push_feed_add_sample"),
        path(
            "push-feeds/<int:pk>/settings/add-from-sample/scan/",
            push_feed_add_sample_scan,
            name="push_feed_add_sample_scan",
        ),
        path(
            "push-feeds/<int:pk>/settings/add-from-sample/collections/",
            push_feed_add_sample_collections,
            name="push_feed_add_sample_collections",
        ),
        path("push-feeds/<int:pk>/delete/", push_feed_delete, name="push_feed_delete"),
        path("push-feeds/<int:pk>/", push_feed_page, name="push_feed_page"),
        path("push-feeds/<int:pk>/upload/", push_feed_upload, name="push_feed_upload"),
        path("push-feeds/<int:pk>/senders/", push_feed_senders, name="push_feed_senders"),
        path(
            "push-feeds/<int:pk>/settings/collections/",
            push_feed_settings_collections,
            name="push_feed_settings_collections",
        ),
        path("push-feeds/<int:pk>/extract-times/", push_feed_extract_times, name="push_feed_extract_times"),
        path("push-feeds/<int:pk>/submit/", push_feed_submit, name="push_feed_submit"),
        path("push-feeds/<int:pk>/prepare/", push_feed_prepare, name="push_feed_prepare"),
        path("push-feeds/<int:pk>/sign/", push_feed_sign, name="push_feed_sign"),
        path("push-feeds/<int:pk>/complete/", push_feed_complete, name="push_feed_complete"),
        path("push-feeds/<int:pk>/deliveries/<int:delivery_pk>/retry/", delivery_retry, name="delivery_retry"),
        path("push-feeds/<int:pk>/senders/add/", push_sender_add, name="push_sender_add"),
        path("push-feeds/<int:pk>/senders/<int:sender_pk>/rotate/", push_sender_rotate, name="push_sender_rotate"),
        path("push-feeds/<int:pk>/senders/<int:sender_pk>/revoke/", push_sender_revoke, name="push_sender_revoke"),
    ]


@hooks.register("register_admin_urls")
def register_upload_wizard_urls():
    from .upload_wizard_views import (
        upload_wizard_provision,
        upload_wizard_step1,
        upload_wizard_step2,
        upload_wizard_step3,
        upload_wizard_step4,
        upload_wizard_step5,
        upload_wizard_upload_sample,
    )

    return [
        path("push-feeds/wizard/step1/", upload_wizard_step1, name="upload_wizard_step1"),
        path("push-feeds/wizard/step2/", upload_wizard_step2, name="upload_wizard_step2"),
        path("push-feeds/wizard/step3/", upload_wizard_step3, name="upload_wizard_step3"),
        path("push-feeds/wizard/step4/", upload_wizard_step4, name="upload_wizard_step4"),
        path("push-feeds/wizard/step5/", upload_wizard_step5, name="upload_wizard_step5"),
        path("push-feeds/wizard/provision/", upload_wizard_provision, name="upload_wizard_provision"),
        path("push-feeds/wizard/upload-sample/", upload_wizard_upload_sample, name="upload_wizard_upload_sample"),
    ]


@hooks.register("register_permissions")
def register_push_feed_permissions():
    """Who sets push feeds up, changes and runs them, and deletes them (``core/feed_permissions.py``);
    and who manages their machine senders (ADR 0034 §4)."""
    from django.contrib.auth.models import Permission

    return Permission.objects.filter(
        content_type__app_label="georivaingestion",
        codename__in=["add_pushfeed", "change_pushfeed", "delete_pushfeed", "manage_push_senders"],
    )
