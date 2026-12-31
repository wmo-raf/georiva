/**
 * A long list of units, cut to those the values can be shown in: each option of a unit
 * list carries in `data-kind` the units it converts to and from (`unit_kinds`, in
 * core/unit_utils.py), and only those of the incoming unit's kind stay on offer.
 *
 * A list in markup names what says its incoming unit: `data-unit-kind` (the kind itself),
 * or `data-unit-from` (the id of the list the incoming unit is chosen from). It is cut as
 * it is opened, so a list added to the page later needs nothing. Any other caller uses
 * `narrow`. What is chosen already always stays, and where the incoming unit is unknown,
 * so does everything: the server says why a choice cannot be.
 */
(function (global) {
    'use strict';

    function narrow(select, kind) {
        Array.from(select.options).forEach(function (option) {
            const own = option.dataset.kind;
            const unfit = Boolean(kind) && Boolean(own) && own !== kind && !option.selected;
            option.hidden = unfit;
            option.disabled = unfit;
        });
    }

    function kindOf(select) {
        if (select.dataset.unitKind) return select.dataset.unitKind;
        const from = document.getElementById(select.dataset.unitFrom);
        const chosen = from && from.options[from.selectedIndex];
        return (chosen && chosen.dataset.kind) || '';
    }

    // Before it opens, by mouse or keyboard alike.
    document.addEventListener('focusin', function (event) {
        if (event.target.matches('select[data-unit-kind], select[data-unit-from]')) {
            narrow(event.target, kindOf(event.target));
        }
    });

    global.GeoRivaUnitChoices = {narrow: narrow};
})(window);
