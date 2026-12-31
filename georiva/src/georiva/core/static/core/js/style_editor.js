/**
 * The style editor of the Variable Styling page: the controls of one
 * `core/_style_form.html`, whichever of the three paths its style was made by
 * (#806). The page can hold two (a Variable style's and the area map's, #992),
 * so everything here is found through the form it is created on:
 *
 * - `data-ids` is the prefix of every element id the form's templates write;
 * - `data-origin` says which editor it is: `ramp` (ramp picker, mode, classes
 *   and Reverse; stops regenerated on every change, no stops table), `template`
 *   (nothing that changes the stops but another template) or `custom` (the
 *   stops or classes table, JSON and Reverse in place). Every control that
 *   belongs to one editor is null on the others;
 * - `data-stops-url` answers a ramp's stops, the preview bar's
 *   `data-legend-url` the legend (and whatever else) the stops would get.
 *
 *     const editor = GeoRivaStyleEditor.create(form, {onStops, onAnswer});
 *     editor.start();
 *
 * `onStops(stops)` is called with the rows whenever they change, `onAnswer` with
 * each answer the legend was drawn from. Nothing here saves anything.
 */
(function (global) {
    'use strict';

    const LEGEND_DELAY_MS = 150;
    const TYPING_DELAY_MS = 300;
    const MIN_CLASSES = 2;

    /**
     * Show `form`'s "Unsaved" note, if unsaved_guard.js loaded (#798):
     * everything else must keep working without it.
     */
    function markDirty(form) {
        if (typeof global.markFormDirty === 'function') {
            global.markFormDirty(form);
        }
    }

    /**
     * The ramp picker whose elements are `ids`-prefixed: a pick fills its
     * hidden input, repaints its toggle and calls `onPick(option)`. Each option
     * carries its own gradient, so no lookup table is needed beside the markup.
     *
     * Delegated from the document because the dropdown's content is not in the
     * DOM at load: the w-dropdown controller hands the subtree to Tippy, which
     * detaches it while the menu is closed and re-parents it on open. That is
     * also why an option names its picker (`data-ramp-picker`) rather than
     * being looked for inside it.
     */
    function rampPicker(ids, onPick) {
        const input = document.getElementById(ids + '-ramp-input');
        const bar = document.getElementById(ids + '-ramp-toggle-bar');
        const name = document.getElementById(ids + '-ramp-toggle-name');
        if (!input) {
            return null;
        }
        document.addEventListener('click', function (event) {
            const option = event.target.closest('.vs-ramp-option');
            if (!option || option.dataset.rampPicker !== ids) {
                return;
            }
            input.value = option.dataset.rampPk;
            name.textContent = option.dataset.rampName;
            bar.style.background = option.dataset.rampGradient;
            option.parentElement.querySelectorAll('.vs-ramp-option').forEach(function (other) {
                other.removeAttribute('aria-current');
            });
            option.setAttribute('aria-current', 'true');
            onPick(option);
        });
        return input;
    }

    function create(form, options) {
        // The origins as the server names them, never spelled here (#806).
        const ORIGIN = JSON.parse(document.getElementById('vs-origin-values').textContent);
        const Classes = GeoRivaSteppedClasses;
        const ids = form.dataset.ids;
        const origin = form.dataset.origin;

        function el(name) {
            return document.getElementById(ids + '-' + name);
        }

        const rampInput = origin === ORIGIN.RAMP ? rampPicker(ids, rampInputsChanged) : null;
        const modeSelect = form.querySelector('[name="mode"]');
        const stepsField = el('steps-field');
        const stepsInput = form.querySelector('[name="steps"]');
        const reverseInput = form.querySelector('[name="reverse"]');
        // The bounds a ramp is laid over, where the form has its own.
        const rangeInputs = [...form.querySelectorAll('[data-ramp-range]')];
        const underSelect = form.querySelector('[name="under"]');
        const overSelect = form.querySelector('[name="over"]');
        const body = el('stops-body');
        const preview = el('preview');
        const reverseButton = el('reverse');
        const applyError = el('apply-error');

        /** Something on this form the database has not been told about. */
        function markEdited() {
            markDirty(form);
        }

        /**
         * A ramp style's ramp, range, mode, classes or reverse changed: its
         * stops are always what the ramp produces (#806), so they follow at once.
         */
        function rampInputsChanged() {
            markEdited();
            regenerate();
        }

        function toggleSteps() {
            if (!modeSelect) {
                return;
            }
            const stepped = modeSelect.value === 'stepped';
            stepsField.style.display = stepped ? '' : 'none';
            // Hidden, a number the browser refuses would stop every save with nothing to see: it goes back
            // to the default. One it accepts is kept, for when the ramp is stepped again.
            if (stepped ? !stepsInput.value : !stepsInput.checkValidity()) {
                stepsInput.value = form.dataset.defaultSteps;
            }
        }

        function readStops() {
            const stops = [];
            body.querySelectorAll('.vs-stop-row').forEach(function (row) {
                const value = parseFloat(row.querySelector('[name="stop_value"]').value);
                let color = row.querySelector('[name="stop_color"]').value.trim();
                if (color && !color.startsWith('#')) {
                    color = '#' + color;
                }
                if (!Number.isNaN(value) && color) {
                    stops.push({value: value, color: color});
                }
            });
            stops.sort(function (a, b) {
                return a.value - b.value;
            });
            return stops;
        }

        /**
         * The rows as they are now: told to the page, and drawn as the preview
         * bar. The server lays the legend out for every page (#790, #812), so
         * the rows are sent to it rather than turned into colours here: the bar
         * is drawn by the same legend.js as the item page's. Asked once the
         * typing settles; an answer overtaken by a later edit, or refused for a
         * half-typed row, leaves everything as it was.
         */
        let legendTimer = null;
        let legendAsked = 0;

        async function fetchLegend(stops) {
            const url = new URL(preview.dataset.legendUrl, window.location.origin);
            url.searchParams.set('stops', JSON.stringify(stops));
            url.searchParams.set('under', underSelect.value);
            url.searchParams.set('over', overSelect.value);
            const response = await fetch(url, {credentials: 'same-origin'});
            return response.ok ? response.json() : null;
        }

        function requestLegend(stops) {
            clearTimeout(legendTimer);
            legendTimer = setTimeout(async function () {
                const asked = ++legendAsked;
                let answer = null;
                try {
                    answer = await fetchLegend(stops);
                } catch (error) {
                    console.error('Styling preview: legend and colours failed', error);
                }
                if (!answer || asked !== legendAsked) {
                    return;
                }
                if (answer.legend) {
                    GeoRivaLegend.render(preview, answer.legend);
                }
                if (options.onAnswer) {
                    options.onAnswer(answer);
                }
            }, LEGEND_DELAY_MS);
        }

        function renderPreview() {
            const stops = readStops();
            if (options.onStops) {
                options.onStops(stops);
            }
            requestLegend(stops);
        }

        /** The picker beside a typed color shows it, once it is one. */
        function showInPicker(text, picker) {
            const color = Classes.pickerValue(text.value);
            if (color) {
                picker.value = color;
            }
        }

        function syncPicker(row) {
            const picker = row.querySelector('.vs-stop-picker');
            if (picker) {
                showInPicker(row.querySelector('[name="stop_color"]'), picker);
            }
        }

        function wireRow(row) {
            row.querySelectorAll('input[type="text"]').forEach(function (input) {
                input.addEventListener('input', function () {
                    syncPicker(row);
                    renderPreview();
                    markEdited();
                });
            });
            const picker = row.querySelector('.vs-stop-picker');
            if (picker) {
                picker.addEventListener('input', function () {
                    // The picker has no alpha channel: keep the stop's own.
                    const text = row.querySelector('[name="stop_color"]');
                    text.value = Classes.picked(text.value, picker.value);
                    renderPreview();
                    markEdited();
                });
            }
            const remove = row.querySelector('.vs-remove-stop');
            if (remove) {
                remove.addEventListener('click', function () {
                    row.remove();
                    renderPreview();
                    markEdited();
                });
            }
            syncPicker(row);
        }

        const rowTemplate = el('stop-row-template');

        function addRow(value, color) {
            const row = rowTemplate.content.firstElementChild.cloneNode(true);
            row.querySelector('[name="stop_value"]').value = value;
            row.querySelector('[name="stop_color"]').value = color;
            body.appendChild(row);
            wireRow(row);
        }

        /**
         * Stepped styles as classes (#566). The stop rows stay the one thing
         * Save reads; the class table is another way to fill them. Which
         * editor shows follows the shape of the stops, not the Rendering
         * dropdown, and is re-decided only when stops arrive wholesale (load,
         * a regenerate from the ramp, Apply JSON) — never mid-edit, so typing a boundary
         * cannot swap the table out from under the cursor.
         */

        const rawTable = el('stops-table');
        const addStopButton = el('add-stop');
        const classPanel = el('classes');
        const classBody = el('classes-body');
        const classRowTemplate = el('class-row-template');
        const rawNote = el('raw-note');
        let classModel = null;

        function chooseEditor() {
            // Only a custom style has a stops table to choose for.
            if (!rawTable) {
                return;
            }
            const stops = readStops();
            // A row readStops skips (blank or half typed) would vanish
            // from a class table, so it keeps the raw one.
            const whole = stops.length === body.querySelectorAll('.vs-stop-row').length;
            classModel = whole ? Classes.fromStops(stops) : null;
            const classMode = classModel !== null;
            classPanel.hidden = !classMode;
            rawTable.hidden = classMode;
            addStopButton.hidden = classMode;
            rawNote.hidden = classMode || !stops.length || rawNote.dataset.stepped !== 'true';
            if (classMode) {
                renderClasses();
            }
        }

        function classRows() {
            return [...classBody.querySelectorAll('.vs-class-row')];
        }

        function renderClasses() {
            classBody.replaceChildren();
            classModel.colors.forEach(function (color, i) {
                const row = classRowTemplate.content.firstElementChild.cloneNode(true);
                const from = row.querySelector('.vs-class-from');
                const to = row.querySelector('.vs-class-to');
                const text = row.querySelector('.vs-class-color');
                const picker = row.querySelector('.vs-stop-picker');
                from.value = classModel.bounds[i];
                to.value = classModel.bounds[i + 1];
                text.value = color;
                showInPicker(text, picker);

                to.addEventListener('input', function () {
                    const next = Classes.setBound(classModel, classRows().indexOf(row) + 1,
                        to.value.trim() === '' ? NaN : Number(to.value));
                    to.setAttribute('aria-invalid', next ? 'false' : 'true');
                    if (next) {
                        classModel = next;
                        const rows = classRows();
                        const k = rows.indexOf(row);
                        if (rows[k + 1]) {
                            rows[k + 1].querySelector('.vs-class-from').value = to.value.trim();
                        }
                        writeClassStops();
                    }
                });
                to.addEventListener('blur', function () {
                    // An unusable boundary snaps back to the last good one.
                    if (to.getAttribute('aria-invalid') === 'true') {
                        to.value = classModel.bounds[classRows().indexOf(row) + 1];
                        to.setAttribute('aria-invalid', 'false');
                    }
                });
                if (i === 0) {
                    // The lowest boundary has no class above to join it.
                    from.readOnly = false;
                    from.removeAttribute('tabindex');
                    from.addEventListener('input', function () {
                        const next = Classes.setBound(classModel, 0,
                            from.value.trim() === '' ? NaN : Number(from.value));
                        from.setAttribute('aria-invalid', next ? 'false' : 'true');
                        if (next) {
                            classModel = next;
                            writeClassStops();
                        }
                    });
                    from.addEventListener('blur', function () {
                        if (from.getAttribute('aria-invalid') === 'true') {
                            from.value = classModel.bounds[0];
                            from.setAttribute('aria-invalid', 'false');
                        }
                    });
                }
                text.addEventListener('input', function () {
                    let value = text.value.trim();
                    if (value && !value.startsWith('#')) {
                        value = '#' + value;
                    }
                    const ok = hexColor.test(value);
                    text.setAttribute('aria-invalid', ok ? 'false' : 'true');
                    if (ok) {
                        setClassColor(row, value, false);
                    }
                });
                picker.addEventListener('input', function () {
                    // The picker has no alpha channel: keep the class's own.
                    const current = classModel.colors[classRows().indexOf(row)];
                    setClassColor(row, Classes.picked(current, picker.value), true);
                });
                row.querySelector('.vs-class-transparent').addEventListener('click', function () {
                    setClassColor(row, Classes.transparent(classModel.colors[classRows().indexOf(row)]), true);
                });
                row.querySelector('.vs-class-add').addEventListener('click', function () {
                    classModel = Classes.split(classModel, classRows().indexOf(row));
                    writeClassStops();
                    renderClasses();
                });
                const removeButton = row.querySelector('.vs-class-remove');
                removeButton.disabled = classModel.colors.length < 2;
                removeButton.addEventListener('click', function () {
                    classModel = Classes.remove(classModel, classRows().indexOf(row));
                    writeClassStops();
                    renderClasses();
                });
                classBody.appendChild(row);
            });
        }

        function setClassColor(row, color, refreshText) {
            const colors = classModel.colors.slice();
            colors[classRows().indexOf(row)] = color;
            classModel = {bounds: classModel.bounds, colors: colors};
            const text = row.querySelector('.vs-class-color');
            if (refreshText) {
                text.value = color;
                text.setAttribute('aria-invalid', 'false');
            }
            showInPicker(text, row.querySelector('.vs-stop-picker'));
            writeClassStops();
        }

        /** The model back into the stop rows — the paired stops generate_stops writes. */
        function writeClassStops() {
            body.replaceChildren();
            Classes.toStops(classModel).forEach(function (stop) {
                addRow(stop.value, stop.color);
            });
            renderPreview();
            markEdited();
        }

        if (addStopButton) {
            addStopButton.addEventListener('click', function () {
                addRow('', '');
                markEdited();
            });
        }

        /**
         * Reverse the colors against fixed values, which is what "reverse a
         * ramp" means once the ramp has been applied — what Reverse does to
         * a custom style's stops. Stepped snapshots survive it because they are
         * a list of doubled class colors, and reversing a doubled list is
         * still a doubled list — the class boundaries stay paired and the
         * values stay ascending.
         */

        function reverseStopsInPlace() {
            const rows = [...body.querySelectorAll('.vs-stop-row')];
            const colors = rows.map(function (row) {
                return row.querySelector('[name="stop_color"]').value;
            }).reverse();
            rows.forEach(function (row, i) {
                row.querySelector('[name="stop_color"]').value = colors[i];
                syncPicker(row);
            });
            renderPreview();
            markEdited();
            if (classModel) {
                chooseEditor();
            }
        }

        /**
         * The same rows as JSON, for pasting a scale in or copying one out.
         * The textarea is only another way to fill the table: Apply rewrites
         * the rows exactly as regenerating from the ramp does, and Save still reads the rows.
         * Colors are held to what VariableStyle.clean() accepts, so a scale
         * that applies here cannot be refused on save.
         */

        const jsonToggle = el('json-toggle');
        const jsonPanel = el('json-panel');
        const jsonText = el('json-text');
        const jsonGutter = el('json-gutter');
        const jsonFlag = el('json-flag');
        const jsonError = el('json-error');
        const jsonErrorBox = el('json-error-box');
        const jsonStatus = el('json-status');
        const hexColor = /^#([0-9a-f]{6}|[0-9a-f]{8})$/i;
        let copiedTimer = null;

        function rowsAsJson() {
            const stops = [];
            body.querySelectorAll('.vs-stop-row').forEach(function (row) {
                const value = parseFloat(row.querySelector('[name="stop_value"]').value);
                let color = row.querySelector('[name="stop_color"]').value.trim();
                if (color && !color.startsWith('#')) {
                    color = '#' + color;
                }
                if (!Number.isNaN(value) && color) {
                    stops.push({value: value, color: color});
                }
            });
            // One stop per line, so stop N is line N + 1 and the gutter
            // lines up with the table.
            return stops.length
                ? '[\n' + stops.map(function (stop) {
                    return '  ' + JSON.stringify(stop);
                }).join(',\n') + '\n]'
                : '[]';
        }

        function renderGutter() {
            const count = jsonText.value.split('\n').length;
            let numbers = '';
            for (let i = 1; i <= count; i++) {
                numbers += (i > 1 ? '\n' : '') + i;
            }
            jsonGutter.textContent = numbers;
            jsonGutter.scrollTop = jsonText.scrollTop;
        }

        function setJsonText(text) {
            jsonText.value = text;
            renderGutter();
        }

        /**
         * Lay the band over `line` (1-based), or hide it. The textarea is
         * scrolled to the line first if it is out of view; the band follows
         * the textarea's own scroll, so it stays on the line.
         */

        function flagJsonLine(line) {
            if (!line) {
                jsonFlag.hidden = true;
                jsonFlag.dataset.line = '';
                return;
            }
            const style = getComputedStyle(jsonText);
            const lineHeight = parseFloat(style.lineHeight);
            const top = (line - 1) * lineHeight;
            if (top < jsonText.scrollTop ||
                top + lineHeight > jsonText.scrollTop + jsonText.clientHeight) {
                jsonText.scrollTop = Math.max(0, top - jsonText.clientHeight / 2);
            }
            jsonFlag.dataset.line = String(line);
            jsonFlag.style.height = lineHeight + 'px';
            placeJsonFlag();
            jsonFlag.hidden = false;
        }

        function placeJsonFlag() {
            if (!jsonFlag.dataset.line) {
                return;
            }
            const style = getComputedStyle(jsonText);
            const lineHeight = parseFloat(style.lineHeight);
            jsonFlag.style.top = (jsonText.offsetTop + parseFloat(style.paddingTop) +
                (Number(jsonFlag.dataset.line) - 1) * lineHeight - jsonText.scrollTop) + 'px';
        }

        function showJsonError(message) {
            jsonError.textContent = message;
            jsonErrorBox.hidden = !message;
        }

        function setJsonStatus(message) {
            jsonStatus.textContent = message;
            clearTimeout(copiedTimer);
            if (message) {
                copiedTimer = setTimeout(function () {
                    jsonStatus.textContent = '';
                }, 2000);
            }
        }

        function parseStopsJson(text) {
            const messages = jsonError.dataset;
            let oneStopPerLine = false;
            const fail = function (template, n) {
                const at = oneStopPerLine
                    ? messages.line.replace('{line}', n + 1)
                    : '';
                return {
                    error: template.replace('{n}', n).replace('{at}', at),
                    line: oneStopPerLine ? n + 1 : null
                };
            };
            let data;
            try {
                data = JSON.parse(text);
            } catch (error) {
                // V8 names the line ("line 3 column 5"); other engines may not.
                const found = /line (\d+)/.exec(error.message);
                return {error: error.message, line: found ? Number(found[1]) : null};
            }
            if (!Array.isArray(data) || !data.length) {
                return fail(messages.notArray);
            }
            // A line is only named when the text is laid out one stop per
            // line, as the export is; otherwise "line 8" could be wrong.
            const lines = text.split('\n');
            oneStopPerLine = lines.length === data.length + 2 &&
                lines[0].trim() === '[';
            const stops = [];
            for (let i = 0; i < data.length; i++) {
                const item = data[i];
                const n = i + 1;
                if (item === null || typeof item !== 'object' || Array.isArray(item)) {
                    return fail(messages.notObject, n);
                }
                if (typeof item.value !== 'number' || !Number.isFinite(item.value)) {
                    return fail(messages.badValue, n);
                }
                if (typeof item.color !== 'string' || !hexColor.test(item.color)) {
                    return fail(messages.badColor, n);
                }
                if (stops.length && item.value < stops[stops.length - 1].value) {
                    return fail(messages.decreasing, n);
                }
                stops.push({value: item.value, color: item.color});
            }
            return {stops: stops};
        }

        if (jsonToggle) {
            jsonToggle.addEventListener('click', function () {
                const open = jsonPanel.hidden;
                jsonPanel.hidden = !open;
                jsonToggle.setAttribute('aria-expanded', String(open));
                if (open) {
                    setJsonText(rowsAsJson());
                    showJsonError('');
                    flagJsonLine(null);
                    setJsonStatus('');
                    jsonText.focus();
                }
            });

            jsonText.addEventListener('input', function () {
                renderGutter();
                // The text moved under the band, so it no longer marks anything.
                flagJsonLine(null);
            });
            jsonText.addEventListener('scroll', function () {
                jsonGutter.scrollTop = jsonText.scrollTop;
                placeJsonFlag();
            });

            el('json-apply').addEventListener('click', function () {
                const result = parseStopsJson(jsonText.value);
                if (result.error) {
                    showJsonError(result.error);
                    flagJsonLine(result.line);
                    return;
                }
                showJsonError('');
                flagJsonLine(null);
                body.replaceChildren();
                result.stops.forEach(function (stop) {
                    addRow(stop.value, stop.color);
                });
                body.querySelectorAll('.vs-stop-row').forEach(syncPicker);
                renderPreview();
                markEdited();
                chooseEditor();
                setJsonText(rowsAsJson());
            });

            el('json-copy').addEventListener('click', async function () {
                try {
                    await navigator.clipboard.writeText(jsonText.value);
                    setJsonStatus(jsonStatus.dataset.copied);
                    return;
                } catch (error) {
                    // Falls through: clipboard access needs a secure context.
                }
                jsonText.select();
                setJsonStatus(document.execCommand('copy')
                    ? jsonStatus.dataset.copied
                    : jsonStatus.dataset.copyFailed);
            });
        }

        /**
         * Regenerating asks the server for the stops the ramp would produce
         * and fills the form with them — the same generate_stops() the
         * model's apply_ramp() runs, so there is one implementation of the
         * sampling and it lives in Python. Nothing is written; the map
         * repaints and Save is still the only thing that persists.
         *
         * Live regeneration can fire several times while an operator types
         * a class count, so only the newest request fills the table.
         */

        let regenerateRequest = 0;

        async function regenerate() {
            if (!rampInput.value) {
                return;
            }
            const params = new URLSearchParams({
                ramp: rampInput.value,
                mode: modeSelect.value
            });
            if (modeSelect.value === 'stepped') {
                params.set('steps', stepsInput.value);
            }
            if (reverseInput.checked) {
                params.set('reverse', '1');
            }
            rangeInputs.forEach(function (input) {
                params.set(input.name, input.value);
            });
            const request = ++regenerateRequest;
            try {
                const response = await fetch(form.dataset.stopsUrl + '?' + params.toString(), {
                    headers: {'Accept': 'application/json'}
                });
                const payload = await response.json();
                if (request !== regenerateRequest) {
                    return;
                }
                if (!response.ok) {
                    showApplyError(payload.error || response.statusText);
                    return;
                }
                showApplyError('');
                body.replaceChildren();
                payload.stops.forEach(function (stop) {
                    addRow(stop.value, stop.color);
                });
                renderPreview();
                // The database still holds the old snapshot.
                markEdited();
            } catch (error) {
                console.error('Regenerating the stops failed', error);
                showApplyError(applyError.dataset.unreachable);
            }
        }

        function showApplyError(message) {
            applyError.replaceChildren();
            applyError.hidden = !message;
            if (message) {
                const item = document.createElement('li');
                item.textContent = message;
                applyError.appendChild(item);
            }
        }

        function rampInputsUsable() {
            const stepped = modeSelect.value === 'stepped';
            return (!stepped || parseInt(stepsInput.value, 10) >= MIN_CLASSES)
                && rangeInputs.every(function (input) {
                    return input.value.trim() !== '' && !Number.isNaN(Number(input.value));
                });
        }

        /**
         * "Change template"'s closed line (#810) names the template the
         * form will save: the picked one, copied from its row.
         */
        const showPickedTemplate = function (radio) {
            const row = radio.closest('.vs-template');
            const swatch = el('template-current-swatch');
            el('template-current-name').textContent =
                row.querySelector('.vs-template-name').textContent;
            el('template-current-levels').textContent =
                row.querySelector('.vs-template-levels').textContent.split(' · ')[0];
            swatch.style.background = row.querySelector('.vs-template-swatch').style.background;
            swatch.hidden = false;
        };
        /**
         * A template style's picker (#807): picking another template shows
         * its bands, and its out-of-range settings, at once. Each radio
         * carries them, so nothing is fetched; Save writes them. The guard
         * sees the change itself, as it does any input in this form.
         */
        function wireTemplates() {
            form.querySelectorAll('input[name="template"][data-stops]').forEach(function (radio) {
                radio.addEventListener('change', function () {
                    if (!radio.checked) {
                        return;
                    }
                    body.replaceChildren();
                    JSON.parse(radio.dataset.stops).forEach(function (stop) {
                        addRow(stop.value, stop.color);
                    });
                    underSelect.value = radio.dataset.under;
                    overSelect.value = radio.dataset.over;
                    showPickedTemplate(radio);
                    markEdited();
                    renderPreview();
                });
            });
        }

        /**
         * Wires the form up, then draws what it opened with. Separate from
         * `create` so that the page has its editor before it is called back.
         */
        function start() {
            body.querySelectorAll('.vs-stop-row').forEach(wireRow);
            if (origin === ORIGIN.RAMP) {
                modeSelect.addEventListener('change', function () {
                    toggleSteps();
                    rampInputsChanged();
                });
                // Numbers are typed a digit at a time; regenerate once they
                // settle, and never for ones the generator would refuse.
                let typingTimer = null;
                [stepsInput, ...rangeInputs].forEach(function (input) {
                    input.addEventListener('input', function () {
                        markEdited();
                        clearTimeout(typingTimer);
                        if (rampInputsUsable()) {
                            typingTimer = setTimeout(regenerate, TYPING_DELAY_MS);
                        }
                    });
                });
                reverseInput.addEventListener('change', rampInputsChanged);
            }
            if (origin === ORIGIN.TEMPLATE) {
                wireTemplates();
            }
            if (reverseButton) {
                reverseButton.addEventListener('click', reverseStopsInPlace);
            }
            [underSelect, overSelect].forEach(function (select) {
                select.addEventListener('change', function () {
                    markEdited();
                    requestLegend(readStops());
                });
            });

            toggleSteps();
            renderPreview();
            chooseEditor();
        }

        return {start: start, readStops: readStops};
    }

    global.GeoRivaStyleEditor = {create: create, rampPicker: rampPicker, markDirty: markDirty};
})(window);
