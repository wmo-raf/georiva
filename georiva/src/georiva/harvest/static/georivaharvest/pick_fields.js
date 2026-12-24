/**
 * The fields picker of an Upstream store (`includes/pick_fields.html`): the
 * wizard's step 4, and "Add from the catalog" on a feed that exists (ADR 0061 §6).
 *
 * A field is read as it is ticked — one map, to colour it by — and its card comes
 * back from the form's `data-read-url`. The form carries the words it shows in
 * `data-reading-label`, `data-reading-one` and `data-failed`.
 */
document.addEventListener('DOMContentLoaded', function () {
    const form = document.getElementById('hwiz-fields');
    if (!form) return;
    const reading = document.querySelector('[data-hwiz-reading]');
    const panel = document.getElementById('hwiz-settings-panel');
    const settings = document.getElementById('hwiz-settings');
    const submits = form.querySelectorAll('button[type="submit"]');
    const readingLabel = form.dataset.readingLabel;
    const readingOne = form.dataset.readingOne;
    const failed = form.dataset.failed;

    // A field is its array's index, or — read at one value of an extra axis — `array-combination` (#830).
    const arrayOf = function (index) { return String(index).split('-')[0]; };
    const box = function (index) { return document.getElementById('use_' + arrayOf(index)); };
    const pick = function (index) { return form.querySelector('[data-pick="' + arrayOf(index) + '"]'); };
    const card = function (index) { return settings.querySelector('[data-settings="' + index + '"]'); };
    const choices = function (array) { return form.querySelector('[data-values="' + array + '"]'); };
    // The fields of an array: itself, or one per combination of the values ticked of each axis.
    const fieldsOf = function (array) {
        const block = choices(array);
        if (!block) return [String(array)];
        let combinations = [0];
        block.querySelectorAll('.gr-map-card__values').forEach(function (axis) {
            // By each value's place on the whole axis: those the feed reads already are not on the page.
            const size = Number(axis.dataset.size);
            const boxes = Array.from(axis.querySelectorAll('.gr-map-card__pick'));
            const next = [];
            combinations.forEach(function (ordinal) {
                boxes.forEach(function (value) {
                    if (value.checked) next.push(ordinal * size + Number(value.dataset.position));
                });
            });
            combinations = next;
        });
        return combinations.map(function (ordinal) { return array + '-' + ordinal; });
    };
    const ticked = function () {
        return Array.from(form.querySelectorAll('.gr-map-card__box:checked')).flatMap(function (b) {
            return fieldsOf(b.id.slice(4));
        });
    };

    // A card out of the form: hidden, and its inputs not sent. Ticked again, it is as it was left.
    const include = function (element, on) {
        element.hidden = !on;
        element.querySelectorAll('input, select, textarea').forEach(function (input) {
            input.disabled = !on;
        });
    };
    const say = function (index, text, problem) {
        const status = pick(index) && pick(index).querySelector('[data-status]');
        if (!status) return;
        status.textContent = text || '';
        status.hidden = !text;
        status.classList.toggle('gr-map-card__status--problem', Boolean(problem));
    };
    // A wind card is in the form while both its parts' cards are.
    const tidy = function () {
        settings.querySelectorAll('[data-wind]').forEach(function (wind) {
            const both = wind.dataset.parts.split(' ').every(function (index) {
                const part = card(index);
                return part && !part.hidden;
            });
            include(wind, both);
        });
        panel.hidden = !settings.querySelector('[data-settings]:not([hidden])');
        settings.querySelectorAll('[data-untick]').forEach(function (button) { button.hidden = false; });
    };

    // Ticks close together are read in one request: the store is opened once for them.
    const pending = new Set();
    let busy = false;
    let timer = null;
    const hold = function (on) {
        submits.forEach(function (button) {
            button.disabled = on;
            const label = button.querySelector('[data-w-progress-target="label"]');
            if (!label) return;
            if (on && !label.dataset.idle) label.dataset.idle = label.textContent;
            if (!on && label.dataset.idle) label.textContent = label.dataset.idle;
            if (on) label.textContent = readingLabel;
        });
    };
    const later = function () {
        clearTimeout(timer);
        hold(true);
        timer = setTimeout(read, 400);
    };
    const place = function (element) {
        const order = Number(element.dataset.order);
        const next = Array.from(settings.querySelectorAll('[data-settings]')).find(function (other) {
            return Number(other.dataset.order) > order;
        });
        settings.insertBefore(element, next || null);
    };
    const read = async function () {
        if (busy) return;
        const wanted = Array.from(pending);
        pending.clear();
        if (!wanted.length) {
            hold(false);
            return;
        }
        busy = true;
        const body = new FormData(form);
        wanted.forEach(function (index) { body.append('want', index); });
        try {
            const response = await fetch(form.dataset.readUrl, {method: 'POST', body: body, credentials: 'same-origin'});
            const answer = await response.json().catch(function () { return {}; });
            // Refused with why: this page is no longer the one open.
            if (!response.ok) throw Object.assign(new Error(response.status), {why: answer.error});
            wanted.forEach(function (index) {
                // Asked for again while this read ran (a place changed): the next read answers for it.
                if (pending.has(index)) return;
                const problem = answer.problems[index];
                say(index, problem, Boolean(problem));
                const html = answer.cards[index];
                if (!html) return;
                const holder = document.createElement('div');
                holder.innerHTML = html.trim();
                const fresh = holder.firstElementChild;
                const old = card(index);
                if (old) old.replaceWith(fresh); else place(fresh);
                include(fresh, ticked().includes(index));
            });
            settings.querySelectorAll('[data-wind]').forEach(function (wind) { wind.remove(); });
            answer.winds.forEach(function (html) {
                const holder = document.createElement('div');
                holder.innerHTML = html.trim();
                const wind = holder.firstElementChild;
                const after = card(wind.dataset.after);
                if (after) after.after(wind);
            });
        } catch (error) {
            wanted.forEach(function (index) { say(index, error.why || failed, true); });
        }
        busy = false;
        tidy();
        if (pending.size) read(); else hold(false);
    };

    // An array's fields as ticked now: each one's card in the form or out, and what has no card read.
    const follow = function (array) {
        const wanted = box(array).checked ? fieldsOf(array) : [];
        settings.querySelectorAll('[data-settings]').forEach(function (existing) {
            const index = existing.dataset.settings;
            if (arrayOf(index) === String(array)) include(existing, wanted.includes(index));
        });
        Array.from(pending).forEach(function (index) {
            if (arrayOf(index) === String(array) && !wanted.includes(index)) pending.delete(index);
        });
        say(array, '');
        const unread = wanted.filter(function (index) { return !card(index); });
        unread.forEach(function (index) { pending.add(index); });
        if (unread.length) {
            say(array, readingOne);
            later();
        }
        tidy();
    };

    form.addEventListener('change', function (event) {
        const target = event.target;
        if (target.classList.contains('gr-map-card__box')) {
            const array = target.id.slice(4);
            const block = choices(array);
            if (block) {
                block.hidden = !target.checked;
                // Ticked with no value of an axis, it is read at that axis's first value.
                if (target.checked) {
                    block.querySelectorAll('.gr-map-card__values').forEach(function (axis) {
                        if (!axis.querySelector('.gr-map-card__pick:checked')) {
                            const first = axis.querySelector('.gr-map-card__pick');
                            if (first) first.checked = true;
                        }
                    });
                }
            }
            follow(array);
        } else if (target.classList.contains('gr-map-card__pick')) {
            follow(target.dataset.array);
        } else if (target.name === 'allow_store' || /^allow_\d+$/.test(target.name)) {
            // What was read with a place taken away is read again without it.
            ticked().forEach(function (index) {
                say(index, readingOne);
                pending.add(index);
            });
            if (pending.size) later();
        }
    });
    settings.addEventListener('click', function (event) {
        const button = event.target.closest('[data-untick]');
        if (!button) return;
        const target = box(button.dataset.untick);
        target.checked = false;
        target.dispatchEvent(new Event('change', {bubbles: true}));
    });
    tidy();

    // A page brought back by the browser's Back button is not reading anything.
    window.addEventListener('pageshow', function () {
        reading.hidden = true;
        submits.forEach(function (button) { button.disabled = false; });
    });
    form.addEventListener('submit', function (event) {
        if (busy || pending.size) {
            event.preventDefault();
            return;
        }
        // A ticked field with no card yet is one GeoRiva is about to read.
        const unread = ticked().some(function (index) { return !card(index); });
        if (!unread) return;
        reading.hidden = false;
        submits.forEach(function (button) { button.disabled = true; });
    });

    const search = document.getElementById('hwiz-search');
    if (!search) return;
    const rows = document.querySelectorAll('[data-search]');
    search.addEventListener('input', function () {
        const wanted = this.value.trim().toLowerCase();
        rows.forEach(function (row) {
            const tick = row.querySelector('input[type="checkbox"]');
            // A ticked card stays in sight: what is chosen is never hidden by a search.
            row.hidden = Boolean(wanted) && !row.dataset.search.includes(wanted) && !(tick && tick.checked);
        });
        // An array's values are shown with it, while it is ticked.
        form.querySelectorAll('[data-values]').forEach(function (block) {
            const array = block.dataset.values;
            block.hidden = !box(array).checked || pick(array).hidden;
        });
    });
});
