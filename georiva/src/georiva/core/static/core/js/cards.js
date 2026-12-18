/* A card listing (core/cards/listing_results.html): a changed sort applies at once, and a card's
   facts, cut to two lines, show whole on hover. */
document.addEventListener('DOMContentLoaded', function () {
    // Delegated on document so it survives the results swap, which
    // replaces the controls on every search keystroke. The row menus
    // need no JS: Wagtail's dropdown is Stimulus-backed and re-attaches.
    document.addEventListener('change', function (event) {
        if (event.target.matches('[data-gr-cards-sort]')) {
            event.target.closest('form').submit();
        }
    });
    // The whole text as the facts' title, the first time the pointer is over them.
    document.addEventListener('mouseover', function (event) {
        const facts = event.target.closest && event.target.closest('.gr-cards-card__facts');
        if (facts && !facts.hasAttribute('title')) {
            facts.setAttribute('title', facts.textContent.replace(/\s+/g, ' ').trim());
        }
    });
});
