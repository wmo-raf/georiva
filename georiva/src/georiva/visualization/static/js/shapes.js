/**
 * Shapes (ADR 0067) on a MapLibre map: a GeoJSON a product wrote, drawn by the page.
 *
 * No tile server draws Shapes; the page fetches the document and draws each
 * feature, a level of a product's areas, in its own shade, darker as the levels
 * go further. Used by the admin's item preview and the dataset item page, so
 * the two draw the same document the same way.
 *
 *     const data = await GeoRivaShapes.fetch(url);
 *     GeoRivaShapes.draw(map, data, {beforeId, opacity, key, levels});
 *     GeoRivaShapes.renderLegend(element, data.features, {map, key});
 *     GeoRivaShapes.setOpacity(map, 0.6);
 *     GeoRivaShapes.remove(map);
 *
 * `levels` is how the product says to show each: `[{level, color, name}]`. The
 * document has neither, so a colour changed shows on areas already made; a level
 * not in it takes the shade of its place.
 *
 * Each level is switched on and off in the legend. `key` names what is drawn (a
 * variable), and the levels switched off are remembered under it for the tab, so
 * the next day's page of the same variable opens as this one was left.
 */
(function (global) {
    'use strict';

    const SOURCE = 'gr-shapes';
    const FILL = 'gr-shapes-fill';
    const LINE = 'gr-shapes-line';
    const OFF_PREFIX = 'gr-shapes-off:';
    const SHADES = ['#fde68a', '#fbbf24', '#f97316', '#dc2626', '#991b1b', '#4c0519'];
    // A fill is see-through at full opacity, so the map beneath is read through it.
    const FILL_SHARE = 0.6;

    /** The document at `url`, fetched with the page's own credentials: a private collection's needs them. */
    async function fetchShapes(url) {
        const response = await fetch(url, {credentials: 'same-origin'});
        if (!response.ok) throw new Error(`Shapes could not be fetched: ${response.status}`);
        return response.json();
    }

    /** Each feature's shade and name: its product's, else the shade of its place among the levels. */
    function shade(features, levels) {
        features.forEach((feature, i) => {
            feature.properties = feature.properties || {};
            const style = levels.find(entry => entry.level === feature.properties.level) || {};
            feature.properties.shade = style.color || SHADES[Math.min(i, SHADES.length - 1)];
            feature.properties.name = style.name || '';
        });
    }

    // Storage may be missing or refuse (a private window): the switches still work, unremembered.
    function levelsOff(key) {
        try {
            const levels = JSON.parse(global.sessionStorage.getItem(OFF_PREFIX + key));
            return Array.isArray(levels) ? levels : [];
        } catch (err) {
            return [];
        }
    }

    function rememberOff(key, levels) {
        try {
            global.sessionStorage.setItem(OFF_PREFIX + key, JSON.stringify(levels));
        } catch (err) {
            // Not remembered.
        }
    }

    /** Draw the levels of `features` that are on. A level holds the ones beyond it, so each stands alone. */
    function filterLevels(map, features) {
        const off = features.filter(feature => feature.properties.off).map(feature => feature.properties.level);
        [FILL, LINE].forEach(id => {
            if (map.getLayer(id)) map.setFilter(id, ['!', ['in', ['get', 'level'], ['literal', off]]]);
        });
    }

    /** Switch one level, on the map and for the pages after this one. */
    function switchLevel(map, features, feature, on, key) {
        feature.properties.off = !on;
        filterLevels(map, features);
        if (!key) return;
        // A level this document does not have keeps what was chosen for it.
        const level = feature.properties.level;
        const others = levelsOff(key).filter(other => other !== level);
        rememberOff(key, on ? others : [...others, level]);
    }

    function remove(map) {
        [FILL, LINE].forEach(id => {
            if (map.getLayer(id)) map.removeLayer(id);
        });
        if (map.getSource(SOURCE)) map.removeSource(SOURCE);
    }

    function setOpacity(map, opacity) {
        if (map.getLayer(FILL)) map.setPaintProperty(FILL, 'fill-opacity', opacity * FILL_SHARE);
        if (map.getLayer(LINE)) map.setPaintProperty(LINE, 'line-opacity', Math.max(opacity, 0.2));
    }

    /** Draw `data` under `beforeId` (the labels), replacing any Shapes drawn before, without the levels off under `key`. */
    function draw(map, data, {beforeId, opacity = 1, key = '', levels = []} = {}) {
        remove(map);
        const features = data.features || [];
        shade(features, levels || []);
        const off = key ? levelsOff(key) : [];
        features.forEach(feature => {
            feature.properties.off = off.includes(feature.properties.level);
        });
        map.addSource(SOURCE, {type: 'geojson', data});
        map.addLayer({
            id: FILL,
            type: 'fill',
            source: SOURCE,
            paint: {'fill-color': ['get', 'shade'], 'fill-opacity': opacity * FILL_SHARE},
        }, beforeId);
        map.addLayer({
            id: LINE,
            type: 'line',
            source: SOURCE,
            paint: {'line-color': ['get', 'shade'], 'line-width': 1.5},
        }, beforeId);
        filterLevels(map, features);
        setOpacity(map, opacity);
    }

    /** `[west, south, east, north]` of the levels that are on, or null when nothing is drawn. */
    function bounds(data) {
        let west = Infinity, south = Infinity, east = -Infinity, north = -Infinity;
        const visit = coordinates => {
            if (typeof coordinates[0] === 'number') {
                west = Math.min(west, coordinates[0]);
                east = Math.max(east, coordinates[0]);
                south = Math.min(south, coordinates[1]);
                north = Math.max(north, coordinates[1]);
                return;
            }
            coordinates.forEach(visit);
        };
        (data.features || []).forEach(feature => {
            if (feature.properties?.off) return;
            if (feature.geometry?.coordinates) visit(feature.geometry.coordinates);
        });
        return west === Infinity ? null : [west, south, east, north];
    }

    /** A unit as printed beside a value: nothing for a quantity with none (an SPI's). */
    function shownUnit(units) {
        const symbol = String(units || '').trim();
        return ['', '1', '-', 'dimensionless', 'none', 'unitless'].includes(symbol.toLowerCase()) ? '' : symbol;
    }

    /** One line per level: its switch, its shade, `≥ 10 mm` or `Heavy rain (≥ 50 mm)`, and how many areas it has, or none. */
    function renderLegend(element, features, {map, key = ''} = {}) {
        const list = document.createElement('ul');
        list.style.cssText = 'list-style:none;margin:0;padding:0';
        features.forEach(feature => {
            const p = feature.properties || {};
            const entry = document.createElement('li');
            const label = document.createElement('label');
            label.className = 'gr-shapes-level';
            label.style.cssText = 'display:flex;align-items:center;gap:0.4rem;font-size:0.8rem;cursor:pointer';
            const box = document.createElement('input');
            box.type = 'checkbox';
            box.checked = !p.off;
            box.style.cssText = 'flex:none;margin:0';
            box.addEventListener('change', () => switchLevel(map, features, feature, box.checked, key));
            const swatch = document.createElement('span');
            swatch.style.cssText = `flex:none;display:inline-block;width:0.9rem;height:0.9rem;border-radius:2px;background:${p.shade}`;
            const level = `${p.direction === 'below' ? '≤' : '≥'} ${p.level} ${shownUnit(p.units)}`.trim();
            const said = p.name ? `${p.name} (${level})` : level;
            const count = p.polygons === 1 ? '1 area' : `${p.polygons ?? 0} areas`;
            label.append(box, swatch, `${said} — ${p.empty ? 'none' : count}`);
            entry.append(label);
            list.append(entry);
        });
        element.replaceChildren(list);
    }

    global.GeoRivaShapes = {fetch: fetchShapes, draw, remove, setOpacity, bounds, renderLegend};
})(window);
