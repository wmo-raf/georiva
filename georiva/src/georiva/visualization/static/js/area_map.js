/**
 * An area map (ADR 0065) on a MapLibre map: asked for, drawn and hovered.
 *
 * The server decides what it shows (#991): the statistic, its stops in the
 * served unit and its legend come in the answer to a request that has the
 * areas computed first. Used by the item page and, with settings nobody has
 * saved, by the Styling page's preview (#993).
 *
 *     const answer = await GeoRivaAreaMap.request(url, {asset, level}, {csrfToken, failed, noValues});
 *     if (answer.areaMap) {
 *         const layer = GeoRivaAreaMap.layer(map, {tooltip, beforeId});
 *         layer.draw(answer.areaMap, GeoRivaAreaMap.tileUrl(base, {...}));
 *         layer.setOpacity(0.6);  // of what is drawn, and of what is drawn after
 *     }
 *
 * Where there is no pointer to hover with, `onTap` is called with the properties of the area
 * tapped, or null when none was or the areas go; `GeoRivaAreaMap.describe` fills a box with them.
 *
 * The legend is the page's to place: `areaMap.legend`, for legend.js, which must
 * be loaded: the hover box writes its values with it.
 */
(function (global) {
    'use strict';

    const SOURCE = 'gr-boundary-source';
    const SOURCE_LAYER = 'boundary_stats';
    const FILL = 'gr-boundary-fill';
    const LINE = 'gr-boundary-line';
    const HOVER = 'gr-boundary-hover';

    /** What an API said was wrong, or null: its `detail`, or a form's first complaint. */
    async function errorDetail(response) {
        try {
            const body = await response.json();
            if (typeof body?.detail === 'string') return body.detail;
            return Object.values(body ?? {}).flat().find(m => typeof m === 'string') ?? null;
        } catch {
            return null;
        }
    }

    /** POST `body`, as JSON or, a FormData, as a form. `{data}`, or `{detail}`: what was wrong, if it was said. */
    async function post(url, body, csrfToken) {
        let detail = null;
        try {
            const isForm = body instanceof FormData;
            const headers = isForm ? {} : {'Content-Type': 'application/json'};
            if (csrfToken) headers['X-CSRFToken'] = csrfToken;
            const res = await fetch(url, {method: 'POST', headers, body: isForm ? body : JSON.stringify(body)});
            if (!res.ok) {
                detail = await errorDetail(res);
                throw new Error(`HTTP ${res.status}`);
            }
            return {data: await res.json()};
        } catch (err) {
            console.error('Area statistics failed:', err);
            return {detail};
        }
    }

    /**
     * Have the areas computed, if they are not there yet. Answers with the `areaMap` to
     * draw — the tiles' version, the statistic, its stops and its legend — or
     * with the `message` to show and whether it is worth a `retry`. `failed`
     * and `noValues` are the messages when the server gives none.
     */
    async function request(url, body, {csrfToken, failed, noValues}) {
        const {data, detail} = await post(url, body, csrfToken);
        if (!data) return {message: detail || failed, retry: true};
        if (!data.has_values) return {message: noValues, retry: false};
        return {areaMap: data};
    }

    // Django hands the page the tile URL with the org/catalog/collection triple
    // already on it — the tile servers have no Host to resolve one from, so
    // which organisation's rows a tile shows is never decided here. Only the
    // parameters the user drives are appended, and the version of what the tiles
    // are drawn from, so one cached before that changed is not shown.
    function tileUrl(base, {variable, time, referenceTime, level, version}) {
        const params = new URLSearchParams({variable, time, admin_level: level, v: version});
        if (referenceTime) params.set('reference_time', referenceTime);
        return `${base}&${params.toString()}`;
    }

    // The area map's colours as a MapLibre expression over the statistic shown.
    // Two stops may share a value, a class's edge, where MapLibre wants them
    // strictly ascending: the second then starts just above it, so the value
    // itself keeps the first one's colour.
    function colourExpression(statistic, stops) {
        const expression = ['interpolate', ['linear'], ['get', statistic]];
        let previous = -Infinity;
        for (const [value, [r, g, b, a]] of stops) {
            const at = value > previous
                ? value
                : previous + Math.max(Math.abs(previous) * Number.EPSILON, Number.MIN_VALUE);
            expression.push(at, `rgba(${r},${g},${b},${a / 255})`);
            previous = at;
        }
        return expression;
    }

    // A fill is see-through at full opacity, so the map beneath is read through it; less so under the pointer.
    function fillOpacity(opacity) {
        return ['case', ['boolean', ['feature-state', 'hovered'], false], 0.85 * opacity, 0.65 * opacity];
    }

    /**
     * The area's name, the statistic the map shows, then the others of mean, min and max, in the
     * served unit. An area holding no cell's centre has a count of 0 and the value of the cell it
     * lies in (#985): the box says so in place of the others, which are that same value.
     */
    function describe(box, areaMap, props) {
        const {statistic, statistic_label: label, unit} = areaMap;
        const part = name => box.querySelector(`[data-part="${name}"]`);
        const value = key => (props[key] != null ? `${GeoRivaLegend.readout(Number(props[key]))} ${unit}`.trim() : '—');

        const small = props.count === 0;

        part('name').textContent = props.name_3 || props.name_2 || props.name_1 || props.name_0 || '—';
        part('label').textContent = label;
        part('shown').textContent = value(statistic);
        ['mean', 'min', 'max'].forEach(key => {
            part(key).textContent = value(key);
            part(key).parentElement.hidden = small || key === statistic;
        });
        part('small').hidden = !small;
    }

    class AreaLayer {
        constructor(map, {tooltip, beforeId, onTap = null}) {
            this.map = map;
            this.tooltip = tooltip;
            this.beforeId = beforeId;
            this.onTap = onTap;
            this.areaMap = null;
            this.tiles = null;
            this.hoveredId = null;
            this.opacity = 1;
            // Stable references for map.on / map.off symmetry
            this._onHover = this._handleHover.bind(this);
            this._onLeave = this._handleLeave.bind(this);
            this._onClick = this._handleClick.bind(this);
        }

        /** Draw `areaMap` from `tiles`; the tiles already drawn are only coloured again. */
        draw(areaMap, tiles) {
            // A tile carries no property for a value an area does not have, so an
            // area without one is in no layer: not drawn, outlined or hovered.
            const filter = ['has', areaMap.statistic];
            const colour = colourExpression(areaMap.statistic, areaMap.stops);

            if (this.areaMap && this.tiles === tiles) {
                this.areaMap = areaMap;
                [FILL, LINE, HOVER].forEach(id => this.map.setFilter(id, filter));
                this.map.setPaintProperty(FILL, 'fill-color', colour);
                return;
            }

            this.remove();
            this.areaMap = areaMap;
            this.tiles = tiles;

            this.map.addSource(SOURCE, {
                type: 'vector',
                tiles: [tiles],
                minzoom: 0,
                maxzoom: 14,
                promoteId: {[SOURCE_LAYER]: 'boundary_id'},
            });
            const layer = (id, type, paint) => this.map.addLayer(
                {id, type, source: SOURCE, 'source-layer': SOURCE_LAYER, filter, paint}, this.beforeId
            );
            layer(FILL, 'fill', {
                'fill-color': colour,
                'fill-opacity': fillOpacity(this.opacity),
            });
            layer(LINE, 'line', {'line-color': 'rgba(255,255,255,0.4)', 'line-width': 0.75});
            layer(HOVER, 'line', {
                'line-color': 'rgba(255,255,255,0.9)',
                'line-width': ['case', ['boolean', ['feature-state', 'hovered'], false], 2, 0],
            });

            this.map.on('mousemove', FILL, this._onHover);
            this.map.on('mouseleave', FILL, this._onLeave);
            if (this.onTap) this.map.on('click', this._onClick);
        }

        /** The outlines stay as they are: they say where the areas are when the fill is gone. */
        setOpacity(opacity) {
            this.opacity = opacity;
            if (this.map.getLayer(FILL)) this.map.setPaintProperty(FILL, 'fill-opacity', fillOpacity(opacity));
        }

        remove() {
            [HOVER, LINE, FILL].forEach(id => {
                if (this.map.getLayer(id)) this.map.removeLayer(id);
            });
            if (this.map.getSource(SOURCE)) this.map.removeSource(SOURCE);
            this.map.off('mousemove', FILL, this._onHover);
            this.map.off('mouseleave', FILL, this._onLeave);
            this.map.off('click', this._onClick);
            if (this.onTap && this.areaMap) this.onTap(null);
            if (this.tooltip) this.tooltip.hidden = true;
            this.hoveredId = null;
            this.areaMap = null;
            this.tiles = null;
        }

        _markHovered(hovered) {
            if (this.hoveredId == null || !this.map.getSource(SOURCE)) return;
            try {
                this.map.setFeatureState(
                    {source: SOURCE, sourceLayer: SOURCE_LAYER, id: this.hoveredId}, {hovered}
                );
            } catch (_) {
            }
        }

        /** Outline one area, or none. */
        outline(id) {
            this._markHovered(false);
            this.hoveredId = id;
            this._markHovered(true);
        }

        _handleClick(e) {
            const [feature] = this.map.queryRenderedFeatures(e.point, {layers: [FILL]});
            this.outline(feature?.id ?? null);
            this.onTap(feature?.properties ?? null);
        }

        _handleHover(e) {
            if (!e.features?.length) return;
            this.map.getCanvas().style.cursor = 'pointer';

            const feature = e.features[0];
            this.outline(feature.id);

            if (this.tooltip && this.areaMap) {
                describe(this.tooltip, this.areaMap, feature.properties);
                this.tooltip.hidden = false;
                this.tooltip.style.left = `${e.point.x + 12}px`;
                this.tooltip.style.top = `${e.point.y - 10}px`;
            }
        }

        _handleLeave() {
            this.map.getCanvas().style.cursor = '';
            this.outline(null);
            if (this.tooltip) this.tooltip.hidden = true;
        }
    }

    global.GeoRivaAreaMap = {
        post,
        request,
        errorDetail,
        tileUrl,
        colourExpression,
        describe,
        layer: (map, options) => new AreaLayer(map, options),
    };
})(window);
