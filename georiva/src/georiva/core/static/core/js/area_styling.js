/**
 * The Area map section of the Variable Styling page: its editors (#992), the
 * live map of the latest item's areas and "Fit to latest item" (#993).
 *
 *     GeoRivaAreaStyling.start({basemapStyleUrl});
 *
 * The map shows the section's settings as they are, saved or not: every change is
 * sent to the server, which answers what a viewer would be given with them
 * saved. No colour is decided here, and nothing is saved. The server is asked
 * for nothing until the operator opens the map or asks for a fit: either may
 * have areas computed.
 */
(function (global) {
    'use strict';

    /** A wait shorter than this is not worth saying anything about. */
    const COMPUTING_DELAY_MS = 250;
    const TYPING_DELAY_MS = 300;
    const WORLD = [-180, -60, 180, 75];

    /**
     * The colours picked in the chooser, before either start is submitted: a
     * template's, which its row carries, or a ramp's over the range typed.
     * `read()` is `{stops, under, over}`, or null until something is picked.
     */
    function chooserColours(chooser, onChange) {
        let colours = null;
        let timer = null;
        let asked = 0;

        async function layRamp(form) {
            const fields = new FormData(form);
            if (!fields.get('ramp')) {
                return;
            }
            const params = new URLSearchParams();
            ['ramp', 'mode', 'steps', 'area_min', 'area_max'].forEach(function (name) {
                params.set(name, fields.get(name) || '');
            });
            const mine = ++asked;
            try {
                const response = await fetch(`${chooser.dataset.stopsUrl}?${params}`);
                // Refused for a half-typed range: the colours stay as they were.
                if (!response.ok || mine !== asked) {
                    return;
                }
                const {stops} = await response.json();
                if (mine !== asked) {
                    return;
                }
                colours = {stops: JSON.stringify(stops), under: chooser.dataset.under, over: chooser.dataset.over};
                onChange();
            } catch (error) {
                console.error('Area map preview: the ramp could not be laid out', error);
            }
        }

        chooser.addEventListener('input', function (event) {
            clearTimeout(timer);
            asked++;
            const field = event.target;
            if (field.name === 'template') {
                colours = {stops: field.dataset.stops, under: field.dataset.under, over: field.dataset.over};
                onChange();
            } else {
                timer = setTimeout(layRamp, TYPING_DELAY_MS, field.form);
            }
        });
        return {
            read: function () {
                return colours;
            }
        };
    }

    /**
     * The map of the latest item's areas in `root`. `settings()` is the form to
     * ask with. One request at a time: a change made while the server is still
     * computing is asked about once it has answered, and the overtaken answer
     * is not drawn.
     */
    function createPreview(root, settings, options) {
        const part = name => root.querySelector(`[data-area="${name}"]`);
        const levels = [...root.querySelectorAll('[data-level]')];
        const computing = part('computing');
        let layer = null;
        let zoomed = false;
        let mapReady = null;
        let asking = false;
        let again = false;

        function openMap() {
            if (!GeoRivaRasterPreview.hasWebGL()) {
                return Promise.reject(root.dataset.noWebgl);
            }
            const [west, south, east, north] = JSON.parse(root.dataset.bounds) || WORLD;
            return new Promise(function (resolve, reject) {
                GeoRivaRasterPreview.createMap({
                    container: part('map'),
                    basemapStyleUrl: options.basemapStyleUrl,
                    basemap: 'light',
                    bounds: [[west, south], [east, north]],
                    compactAttribution: true
                }, function (map) {
                    layer = GeoRivaAreaMap.layer(map, {
                        tooltip: document.getElementById('vs-area-tooltip'),
                        beforeId: GeoRivaBasemap.anchorId
                    });
                    resolve();
                }).catch(function (error) {
                    console.error('Area map preview: basemap style failed', error);
                    reject(root.dataset.styleFailed);
                });
            });
        }

        function say(message, retry) {
            part('notice').hidden = !message;
            part('message').textContent = message || '';
            part('retry').hidden = !retry;
        }

        function drawLegend(areaMap) {
            part('legend').hidden = !areaMap;
            if (!areaMap) {
                return;
            }
            const {legend} = areaMap;
            part('title').textContent = legend.title;
            part('units').textContent = areaMap.unit;
            part('note').textContent = legend.note;
            part('note').hidden = !legend.note;
            GeoRivaLegend.render(part('scale'), legend);
        }

        /** Zoom to the areas the first time any are drawn; from then on the view is the operator's. */
        function zoomOnce(bounds) {
            if (zoomed || !bounds) {
                return;
            }
            zoomed = true;
            const [west, south, east, north] = bounds;
            layer.map.fitBounds([[west, south], [east, north]], {padding: 20, duration: 0});
        }

        function draw(answer, level) {
            const {areaMap} = answer;
            drawLegend(areaMap);
            if (!areaMap) {
                layer.remove();
                say(answer.message, answer.retry);
                return;
            }
            say(null);
            part('item').textContent = areaMap.item_label;
            layer.draw(areaMap, GeoRivaAreaMap.tileUrl(window.location.origin + root.dataset.tilesUrl, {
                variable: root.dataset.variable,
                time: areaMap.time,
                referenceTime: areaMap.reference_time,
                level: level,
                version: areaMap.version
            }));
            zoomOnce(areaMap.bounds);
        }

        async function ask() {
            if (asking) {
                again = true;
                return;
            }
            asking = true;
            let slow = null;
            try {
                // The map first: without one, nothing is worth computing.
                mapReady = mapReady || openMap();
                await mapReady;
                slow = setTimeout(function () {
                    say(null);
                    computing.hidden = false;
                }, COMPUTING_DELAY_MS);
                do {
                    again = false;
                    const level = levels.find(button => button.getAttribute('aria-pressed') === 'true').dataset.level;
                    const body = settings();
                    body.set('level', level);
                    const answer = await GeoRivaAreaMap.request(root.dataset.url, body, {
                        csrfToken: options.csrfToken,
                        failed: root.dataset.failed,
                        noValues: root.dataset.noValues
                    });
                    if (!again) {
                        draw(answer, level);
                    }
                } while (again);
            } catch (reason) {
                // No map to draw on: its own words for why, or nothing went as it should.
                say(typeof reason === 'string' ? reason : root.dataset.failed, false);
                console.error('Area map preview failed', reason);
            } finally {
                clearTimeout(slow);
                computing.hidden = true;
                asking = false;
            }
        }

        levels.forEach(function (button) {
            button.addEventListener('click', function () {
                levels.forEach(other => other.setAttribute('aria-pressed', String(other === button)));
                ask();
            });
        });
        part('retry').addEventListener('click', ask);

        return {
            /** The settings changed. Nothing is asked while the map is out of sight; opening it asks. */
            refresh: function () {
                if (!root.hidden) {
                    ask();
                }
            }
        };
    }

    /**
     * "Fit to latest item": fills the range beside the button in, as if typed.
     * What the operator types there while it is computing is kept instead.
     */
    function wireFit(button, statistic, csrfToken) {
        const form = button.form;
        const bounds = [form.querySelector('[name="area_min"]'), form.querySelector('[name="area_max"]')];
        const status = form.querySelector('[data-area-fit-status]');
        let typed = false;
        bounds.forEach(input => input.addEventListener('input', function () {
            typed = true;
        }));

        button.addEventListener('click', async function () {
            const asked = statistic.value;
            const body = new FormData();
            body.set('area_statistic', asked);
            typed = false;
            button.disabled = true;
            status.textContent = status.dataset.computing;
            const {data, detail} = await GeoRivaAreaMap.post(button.dataset.url, body, csrfToken);
            button.disabled = false;
            if (statistic.value !== asked) {
                status.textContent = '';  // another statistic's numbers by now
                return;
            }
            if (!data) {
                status.textContent = detail || status.dataset.failed;
                return;
            }
            if (typed) {
                status.textContent = status.dataset.kept;
                return;
            }
            bounds[0].value = data.min;
            bounds[1].value = data.max;
            // The editor lays its ramp again, and the form is unsaved, as when they are typed.
            bounds.forEach(input => input.dispatchEvent(new Event('input', {bubbles: true})));
            status.textContent = status.dataset.done.replace('{item}', data.item_label);
        });
        statistic.addEventListener('change', function () {
            status.textContent = '';
            button.hidden = statistic.value === statistic.form.dataset.sum;
        });
    }

    function start(options) {
        const section = document.getElementById('vs-area-map');
        const statistic = section.querySelector('[name="area_statistic"]');
        if (!statistic) {
            return;  // no area map to set up
        }
        const csrfToken = section.querySelector('[name="csrfmiddlewaretoken"]').value;
        const styleForm = document.getElementById('vs-area-style-form');
        const sumForm = document.getElementById('vs-area-sum-form');
        const chooser = document.getElementById('vs-area-chooser');
        const root = document.getElementById('vs-areas-panel');
        let editor = null;
        let picked = null;

        /** What the server is to draw with; a setting the page has no form for is as saved. */
        function settings() {
            const body = new FormData();
            body.set('area_statistic', statistic.value);
            if (statistic.value === statistic.form.dataset.sum) {
                if (sumForm) {
                    body.set('ramp', sumForm.querySelector('[name="ramp"]').value);
                    if (sumForm.querySelector('[name="reverse"]').checked) {
                        body.set('reverse', 'on');
                    }
                }
                return body;
            }
            const colours = editor ? {
                stops: JSON.stringify(editor.readStops()),
                under: styleForm.querySelector('[name="under"]').value,
                over: styleForm.querySelector('[name="over"]').value
            } : picked && picked.read();
            Object.entries(colours || {}).forEach(([name, value]) => body.set(name, value));
            return body;
        }

        const preview = root && root.dataset.url ? createPreview(root, settings, {...options, csrfToken}) : null;

        function changed() {
            if (preview) {
                preview.refresh();
            }
        }

        statistic.addEventListener('change', changed);
        if (styleForm) {
            // The same editor on its own form; it draws its own bar and touches nothing of the raster's.
            editor = GeoRivaStyleEditor.create(styleForm, {onAnswer: changed});
            editor.start();
            if ('scratch' in styleForm.dataset) {
                // As for a Variable style: land with the stops as JSON open.
                document.getElementById('vs-area-json-toggle').click();
            }
        }
        if (sumForm) {
            GeoRivaStyleEditor.rampPicker(sumForm.dataset.ids, function () {
                GeoRivaStyleEditor.markDirty(sumForm);
                changed();
            });
            sumForm.querySelector('[name="reverse"]').addEventListener('change', changed);
        }
        if (chooser) {
            picked = chooserColours(chooser, changed);
        }
        section.querySelectorAll('[data-area-fit]').forEach(button => wireFit(button, statistic, csrfToken));

        // The Preview panel shows the raster or the areas, never both.
        const raster = document.getElementById('vs-raster-preview');
        const views = [...document.querySelectorAll('[data-preview-view]')];

        function show(view) {
            raster.hidden = view !== 'raster';
            root.hidden = view !== 'areas';
            views.forEach(button => button.setAttribute('aria-pressed', String(button.dataset.previewView === view)));
            changed();
        }

        views.forEach(button => button.addEventListener('click', () => show(button.dataset.previewView)));
        document.getElementById('vs-area-show').addEventListener('click', function () {
            show('areas');
            root.scrollIntoView({block: 'nearest'});
        });
    }

    global.GeoRivaAreaStyling = {start: start};
})(window);
