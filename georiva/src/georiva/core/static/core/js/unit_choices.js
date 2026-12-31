/**
 * A long list of units, cut to those the values can be shown in. A list in markup names
 * what says so: `data-unit-fits`, the ids of the units its incoming unit is shown in
 * (`units_offered`, in core/unit_utils.py), or `data-unit-from`, the id of the list the
 * incoming unit is chosen from, whose options each carry `data-fits`.
 *
 * It is cut as it is opened, so a list added to the page later needs nothing. Any other
 * caller uses `narrow`. What is chosen already always stays, and where the incoming unit
 * is unknown, so does everything: the server says why a choice cannot be.
 */
(function (global) {
    'use strict';

    const ids = function (said) {
        return said ? said.trim().split(/\s+/) : [];
    };

    /** Leaves on offer the units whose ids are in `fits`. None: every unit. **/
    function narrow(select, fits) {
        const kept = new Set((fits || []).map(String));
        Array.from(select.options).forEach(function (option) {
            // A choice that is no unit, such as the blank one, always stays.
            const isUnit = /^\d+$/.test(option.value);
            const unfit = kept.size > 0 && isUnit && !kept.has(option.value) && !option.selected;
            option.hidden = unfit;
            option.disabled = unfit;
        });
    }

    function fitsOf(select) {
        if (select.dataset.unitFits) return ids(select.dataset.unitFits);
        const from = document.getElementById(select.dataset.unitFrom);
        const chosen = from && from.options[from.selectedIndex];
        return ids(chosen && chosen.dataset.fits);
    }

    // Before it opens, by mouse or keyboard alike.
    document.addEventListener('focusin', function (event) {
        if (event.target.matches('select[data-unit-fits], select[data-unit-from]')) {
            narrow(event.target, fitsOf(event.target));
        }
    });

    global.GeoRivaUnitChoices = {narrow: narrow};
})(window);
