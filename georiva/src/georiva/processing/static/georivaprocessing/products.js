/* A derived product's pages (ADR 0066 §24): a step's value that may be several shows either its one
   value or its several, never both — the one value's field is hidden while "One value or several"
   says several. Without this script both are shown, and the server reads the one chosen.
   The wizard's Outputs step asks for a new catalog's name and boundary the same way: only while
   "A new catalog" is chosen.
   A step's levels are rows, added and removed here (_level_rows.html). */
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

    // A row added is a copy of the last, emptied, in the first shade no row has.
    const levelRows = function (levels) {
        const shades = JSON.parse(levels.dataset.shades);
        const rows = function () {
            return Array.from(levels.querySelectorAll('[data-gr-level]'));
        };
        const color = function (row) {
            return row.querySelector('input[type="color"]');
        };
        const empty = function (row) {
            row.querySelectorAll('input[type="text"]').forEach(function (input) {
                input.value = '';
            });
        };
        levels.querySelector('[data-gr-level-add]')?.addEventListener('click', function () {
            const held = rows();
            const used = held.map(function (row) { return color(row).value.toLowerCase(); });
            const row = held[held.length - 1].cloneNode(true);
            row.querySelectorAll('[id]').forEach(function (element) { element.removeAttribute('id'); });
            empty(row);
            color(row).value = shades.find(function (shade) { return !used.includes(shade); }) || shades[shades.length - 1];
            held[held.length - 1].after(row);
            row.querySelector('input').focus();
        });
        levels.addEventListener('click', function (event) {
            const button = event.target.closest('[data-gr-level-remove]');
            if (!button) return;
            const row = button.closest('[data-gr-level]');
            const held = rows();
            if (held.length === 1) {
                empty(row);
                row.querySelector('input').focus();
                return;
            }
            const first = held[0].querySelector('input').id;
            row.remove();
            // The field's label names the first row's value.
            const left = rows();
            if (first) left[0].querySelector('input').id = first;
            left[Math.min(held.indexOf(row), left.length - 1)].querySelector('input').focus();
        });
    };

    document.addEventListener('DOMContentLoaded', function () {
        document.querySelectorAll('[data-gr-levels]').forEach(levelRows);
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
