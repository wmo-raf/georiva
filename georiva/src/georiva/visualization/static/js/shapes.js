/**
 * Shapes (ADR 0067) on a MapLibre map: a GeoJSON a product wrote, drawn by the page.
 *
 * No tile server draws Shapes; the page fetches the document and draws each
 * feature, a level of a product's areas, in its own shade, darker as the levels
 * go further. Used by the admin's item preview and the dataset item page, so
 * the two draw the same document the same way.
 *
 *     const data = await GeoRivaShapes.fetch(url);
 *     GeoRivaShapes.draw(map, data, {beforeId, opacity});
 *     GeoRivaShapes.renderLegend(element, data.features);
 *     GeoRivaShapes.setOpacity(map, 0.6);
 *     GeoRivaShapes.remove(map);
 */
(function (global) {
    'use strict';

    const SOURCE = 'gr-shapes';
    const FILL = 'gr-shapes-fill';
    const LINE = 'gr-shapes-line';
    const SHADES = ['#fde68a', '#fbbf24', '#f97316', '#dc2626', '#991b1b', '#4c0519'];
    // A fill is see-through at full opacity, so the map beneath is read through it.
    const FILL_SHARE = 0.6;

    /** The document at `url`, fetched with the page's own credentials: a private collection's needs them. */
    async function fetchShapes(url) {
        const response = await fetch(url, {credentials: 'same-origin'});
        if (!response.ok) throw new Error(`Shapes could not be fetched: ${response.status}`);
        return response.json();
    }

    /** Each feature's shade, in the order the levels were written. */
    function shade(features) {
        features.forEach((feature, i) => {
            feature.properties = feature.properties || {};
            feature.properties.shade = SHADES[Math.min(i, SHADES.length - 1)];
        });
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

    /** Draw `data` under `beforeId` (the labels), replacing any Shapes drawn before. */
    function draw(map, data, {beforeId, opacity = 1} = {}) {
        remove(map);
        shade(data.features || []);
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
        setOpacity(map, opacity);
    }

    /** `[west, south, east, north]` of everything drawn, or null when there is nothing. */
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
            if (feature.geometry?.coordinates) visit(feature.geometry.coordinates);
        });
        return west === Infinity ? null : [west, south, east, north];
    }

    /** A unit as printed beside a value: nothing for a quantity with none (an SPI's). */
    function shownUnit(units) {
        const symbol = String(units || '').trim();
        return ['', '1', '-', 'dimensionless', 'none', 'unitless'].includes(symbol.toLowerCase()) ? '' : symbol;
    }

    /** One line per level: its shade, `≥ 10 mm`, and how many areas it has, or none. */
    function renderLegend(element, features) {
        const list = document.createElement('ul');
        list.style.cssText = 'list-style:none;margin:0;padding:0';
        features.forEach(feature => {
            const p = feature.properties || {};
            const entry = document.createElement('li');
            entry.style.cssText = 'display:flex;align-items:center;gap:0.4rem;font-size:0.8rem';
            const swatch = document.createElement('span');
            swatch.style.cssText = `display:inline-block;width:0.9rem;height:0.9rem;border-radius:2px;background:${p.shade}`;
            const level = `${p.direction === 'below' ? '≤' : '≥'} ${p.level} ${shownUnit(p.units)}`.trim();
            const count = p.polygons === 1 ? '1 area' : `${p.polygons ?? 0} areas`;
            entry.append(swatch, `${level} — ${p.empty ? 'none' : count}`);
            list.append(entry);
        });
        element.replaceChildren(list);
    }

    global.GeoRivaShapes = {fetch: fetchShapes, draw, remove, setOpacity, bounds, renderLegend};
})(window);
