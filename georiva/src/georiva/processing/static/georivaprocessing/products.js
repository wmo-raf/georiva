/* A derived product's pages (ADR 0066 §24): a step's value that may be several shows either its one
   value or its several, never both — the one value's field is hidden while "One value or several"
   says several. Without this script both are shown, and the server reads the one chosen. */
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

    document.addEventListener('DOMContentLoaded', function () {
        document.querySelectorAll('select[data-gr-variant-of]').forEach(function (choice) {
            follow(choice);
            choice.addEventListener('change', function () {
                follow(choice);
            });
        });
    });
})();
