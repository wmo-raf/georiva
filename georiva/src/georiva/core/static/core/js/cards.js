/* A card listing's sort (core/cards/listing_results.html): a changed select applies at once. */
document.addEventListener('DOMContentLoaded', function () {
    // Delegated on document so it survives the results swap, which
    // replaces the controls on every search keystroke. The row menus
    // need no JS: Wagtail's dropdown is Stimulus-backed and re-attaches.
    document.addEventListener('change', function (event) {
        if (event.target.matches('[data-gr-cards-sort]')) {
            event.target.closest('form').submit();
        }
    });
});
