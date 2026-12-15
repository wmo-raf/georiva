/**
 * The arrows through time on the Variable Styling page's preview map (#570), the
 * Raster view's and the Area map view's: templates/core/_preview_steps.html.
 *
 *     const steps = GeoRivaPreviewStepper.create(async function (frame) {...}, onBusy);
 *     steps.item();   // the item on screen
 *
 * Each press asks the server for the neighbouring item of the same run and hands
 * it to `show(frame)`, which draws it and resolves to whether that is now the
 * item on screen. One press at a time: the arrows wait until it has been shown,
 * and `onBusy(busy)` is told. Nothing is remembered: a reload goes back to the
 * latest item.
 */
(function (global) {
    'use strict';

    function create(show, onBusy) {
        const root = document.getElementById('vs-step');
        const time = document.getElementById('vs-step-time');
        const run = document.getElementById('vs-step-run');
        const buttons = {
            prev: document.getElementById('vs-step-prev'),
            next: document.getElementById('vs-step-next')
        };
        const more = {prev: 'hasPrev' in root.dataset, next: 'hasNext' in root.dataset};
        let item = root.dataset.item;
        let runText = run.textContent;
        let busy = false;

        function setBusy(now) {
            busy = now;
            Object.entries(buttons).forEach(function ([direction, button]) {
                button.disabled = busy || !more[direction];
            });
            if (onBusy) {
                onBusy(busy);
            }
        }

        async function step(direction) {
            if (busy) {
                return;
            }
            const before = item;
            let shown = false;
            run.textContent = runText;
            run.classList.remove('vs-step-failed');
            setBusy(true);
            try {
                const params = new URLSearchParams({item: item, direction: direction});
                const response = await fetch(`${root.dataset.url}?${params}`, {headers: {'Accept': 'application/json'}});
                if (!response.ok) {
                    throw new Error(`HTTP ${response.status}`);
                }
                const frame = await response.json();
                if (frame.item === null) {
                    // An end of the run: nothing moved, and that direction has
                    // nothing left to offer.
                    more[direction] = false;
                    shown = true;
                    return;
                }
                item = String(frame.itemPk);
                shown = await show(frame);
                if (shown) {
                    time.textContent = frame.time;
                    runText = frame.referenceTime ? `${run.dataset.runLabel} ${frame.referenceTime}` : '';
                    run.textContent = runText;
                    more.prev = frame.hasPrev;
                    more.next = frame.hasNext;
                }
            } catch (error) {
                console.error('Stepping the preview failed', error);
                shown = false;
            } finally {
                if (!shown) {
                    item = before;
                    // The failure takes the run line's place until the next step.
                    run.textContent = run.dataset.failed;
                    run.classList.add('vs-step-failed');
                }
                setBusy(false);
            }
        }

        Object.entries(buttons).forEach(function ([direction, button]) {
            button.addEventListener('click', () => step(direction));
        });
        setBusy(false);

        return {item: () => item};
    }

    global.GeoRivaPreviewStepper = {create: create};
})(window);
