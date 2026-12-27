/* A derived product's pages (ADR 0066 §24): a step's value that may be several shows either its one
   value or its several, never both — the one value's field is hidden while "One value or several"
   says several. Without this script both are shown, and the server reads the one chosen.
   The wizard's Outputs step asks for a new catalog's name and boundary the same way: only while
   "A new catalog" is chosen. */
(function () {
    'use strict';

    const fieldOf = function (input) {
        return input.closest('.w-field__wrapper') || input.closest('.w-field') || input;
    };

    const follow = function (choice) {
        const key = choice.dataset.grVariantOf;
        const several = choice.value !== '';
        document.querySelectorAll('[data-gr-single-of="' + CSS.escape(key) + '"]').forEach(function (input) {
            fieldOf(input).hidden = several;
        });
    };

    const followCatalog = function (choice) {
        document.querySelectorAll('[data-gr-new-catalog-field]').forEach(function (input) {
            fieldOf(input).hidden = choice.value !== '';
        });
    };

    document.addEventListener('DOMContentLoaded', function () {
        const catalog = document.querySelector('select[data-gr-new-catalog]');
        if (catalog) {
            followCatalog(catalog);
            catalog.addEventListener('change', function () {
                followCatalog(catalog);
            });
        }
        document.querySelectorAll('select[data-gr-variant-of]').forEach(function (choice) {
            follow(choice);
            choice.addEventListener('change', function () {
                follow(choice);
            });
        });
    });
})();
