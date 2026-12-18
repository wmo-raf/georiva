/* A card listing (core/cards/listing_results.html): a changed sort applies at once, and a card's
   facts, cut to two lines, end with an ellipsis where cut and show whole on hover. */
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
    // Facts cut short are marked, for cards.css to end them with an ellipsis: as the page opens, as
    // a card's width changes, and when the header search swaps the results in.
    const cut = new ResizeObserver(function (entries) {
        entries.forEach(function (entry) { markCut(entry.target); });
    });
    function markCut(facts) {
        facts.classList.toggle('gr-cards-card__facts--cut', facts.scrollHeight > facts.clientHeight + 1);
    }
    function watchFacts() {
        document.querySelectorAll('.gr-cards-card__facts').forEach(function (facts) {
            cut.observe(facts);
            markCut(facts);
        });
    }
    watchFacts();
    document.addEventListener('w-swap:success', watchFacts);
});
