'use strict';

class ItemDetailMap {

    // ── Constants ──────────────────────────────────────────────────────────

    static BOUNDARY_SOURCE = 'gr-boundary-source';
    static BOUNDARY_FILL = 'gr-boundary-fill';
    static BOUNDARY_LINE = 'gr-boundary-line';
    static BOUNDARY_HOVER = 'gr-boundary-hover';
    static LIGHT_BASEMAPS = new Set(['light']);

    // ── Constructor ────────────────────────────────────────────────────────

    constructor(config) {
        this.config = config;

        // Map
        this.map = null;
        this.deckOverlay = null;
        this.deckgl = null;
        this.tooltipControl = null;
        this.labelsVisible = true;
        this.boundariesVisible = true;
        this.currentUnits = '';
        this.currentRasterLayer = null;
        this.currentBasemap = 'light';
        this.currentVarSlug = config.activeVarSlug;
        this.layerMode = 'raster';
        // The levels offered for the current variable — the server rendered the
        // control to match, so this agrees with the initial markup.
        this.activeLevel = this._availableLevels()[0] ?? null;
        // The variable whose raster was last loaded, and the layer last asked
        // for: an answer to an earlier request is dropped.
        this.rasterVarSlug = null;
        this.layerRequest = 0;

        // EDR / parameters
        this.edrData = null;
        this.parameterNames = {};

        // Boundary hover
        this.hoveredBoundaryId = null;
        this.boundaryTooltipEl = document.getElementById('grBoundaryTooltip');
        // The statistic, unit, stops and legend of the areas drawn, as the server answered them.
        this.areaMap = null;
        this.lastPickInfo = null;

        // Timeseries
        this.tsMarker = null;
        this.tsChart = null;
        this.tsPoint = null;
        this.currentPopup = null;
        // The reference_time the point request sends: the pressed choice of the
        // run toggle, which only a forecast item renders (#904). '' sends none.
        this.tsRunToggle = document.getElementById('grTsRunToggle');
        this.tsRun = this.tsRunToggle?.querySelector('[aria-pressed="true"]')?.dataset.tsRun ?? '';
        this.tsRequest = 0;

        // Stable references for map.on / map.off symmetry
        this._onBoundaryHover = this._handleBoundaryHover.bind(this);
        this._onBoundaryLeave = this._handleBoundaryLeave.bind(this);

        this._initMap();
        this._initFilterToggles();
    }

    // ── Map initialisation ─────────────────────────────────────────────────

    async _initMap() {
        const style = await GeoRivaBasemap.load(this.config.basemapStyleUrl, {
            basemap: this.currentBasemap,
            labels: this.labelsVisible,
            boundaries: this.boundariesVisible,
        });

        this.map = new maplibregl.Map({
            container: 'grMap',
            style,
            center: [0, 20],
            zoom: 2,
            attributionControl: false,
        });

        // OpenFreeMap, OpenMapTiles and OpenStreetMap ask to be credited. The text
        // comes from the tile source itself. Bottom-left, under the legend: the
        // toolbar and readout own the bottom-right.
        this.map.addControl(new maplibregl.AttributionControl(), 'bottom-left');

        this.map.on('mousemove', e => {
            const el = document.getElementById('grMapCoords');
            if (el) el.textContent = `${e.lngLat.lat.toFixed(4)}, ${e.lngLat.lng.toFixed(4)}`;
        });

        this.map.on('zoom', () => this._updateZoomReadout());
        this._updateZoomReadout();

        this.map.on('load', () => this._onMapLoad());
    }

    async _onMapLoad() {
        this.deckOverlay = new deck.MapboxOverlay({interleaved: true, layers: []});
        this.map.addControl(this.deckOverlay);
        this.deckgl = await this._waitForDeck(() => this.deckOverlay._deck);

        this._setupMapControls();
        this._setupOpacitySlider();
        this._setupVariableButtons();
        this._setupLayerSwitcher();
        this._setupLevelSelector();
        this._setupMapClickAnalysis();
        this._setupLegendToggle();
        this._updateTheme(this.currentBasemap);

        document.getElementById('grTsClose').addEventListener('click', () => this._closeTsPanel());
        this._setupTsRunToggle();
        window.addEventListener('resize', () => {
            if (this.tsChart) this.tsChart.resize();
        });

        await this._loadEdrMetadata();
    }

    _waitForDeck(getDeck) {
        return new Promise(resolve => {
            (function poll() {
                const d = getDeck();
                if (d && d.getCanvas()) resolve(d);
                else setTimeout(poll, 100);
            })();
        });
    }

    // ── EDR metadata ───────────────────────────────────────────────────────

    async _loadEdrMetadata() {
        try {
            const res = await fetch(this.config.edrUrl);
            if (!res.ok) throw new Error(`EDR fetch failed: ${res.status}`);
            this.edrData = await res.json();
        } catch (e) {
            // EDR only supplies parameter styling and the fitBounds extent —
            // the raster itself is placed by the item bounds, so keep going.
            console.error('Failed to load EDR metadata:', e);
        }

        this.parameterNames = this.edrData?.parameter_names || {};

        const bbox = this.edrData?.extent?.spatial?.bbox?.[0] || this.config.itemBounds;
        if (bbox?.length === 4) {
            this.map.fitBounds([[bbox[0], bbox[1]], [bbox[2], bbox[3]]], {padding: 60, duration: 500});
        }

        await this._applyLayerMode();
    }

    // ── Layer mode orchestration ────────────────────────────────────────────

    async _applyLayerMode() {
        const request = ++this.layerRequest;
        this._showAreaNotice(null);
        this._showLoading(true);

        if (this.layerMode === 'raster') {
            this._removeBoundaryLayer();
            await this._loadRasterLayer();
        } else {
            await this._showAreaMap(request);
        }

        if (request === this.layerRequest) this._showLoading(false);
    }

    /**
     * Draw the areas of the active level once their statistics are there, and
     * the raster until then (ADR 0065). When they cannot be had, the raster
     * stays and the viewer is told why.
     */
    async _showAreaMap(request) {
        // Another variable's raster or areas say nothing about this one.
        if (this.rasterVarSlug !== this.currentVarSlug) {
            this._removeBoundaryLayer();
            await this._loadRasterLayer();
            if (request !== this.layerRequest) return;
        }

        this._showLoading(true, {computing: true});
        const answer = await this._requestAreaStatistics(this.currentVarSlug, this.activeLevel);
        if (request !== this.layerRequest) return;

        if (answer.areaMap) {
            this._clearRasterLayer();
            this._loadBoundaryLayer(answer.areaMap);
            return;
        }
        this._setLayerMode('raster');
        this._removeBoundaryLayer();
        if (!this.currentRasterLayer) await this._loadRasterLayer();
        if (request === this.layerRequest) this._showAreaNotice(answer);
    }

    /**
     * Have the statistics of a variable's asset at a level computed, if they
     * are not there yet. Answers with the `areaMap` to draw — the tiles'
     * version, the statistic, its stops and its legend — or with the `message`
     * to show and whether it is worth a `retry`.
     */
    async _requestAreaStatistics(variableSlug, level) {
        const notice = document.getElementById('grMapAreaNotice');
        let detail = null;
        try {
            const headers = {'Content-Type': 'application/json'};
            if (this.config.csrfToken) headers['X-CSRFToken'] = this.config.csrfToken;
            const res = await fetch('/api/analysis/area-statistics/', {
                method: 'POST',
                headers,
                body: JSON.stringify({asset: this.config.boundaryAssetsByVariable[variableSlug], level}),
            });
            if (!res.ok) {
                detail = await this._apiErrorDetail(res);
                throw new Error(`HTTP ${res.status}`);
            }
            const data = await res.json();
            if (!data.has_values) return {message: notice.dataset.noValues, retry: false};
            return {areaMap: data};
        } catch (err) {
            console.error('Area statistics failed:', err);
            return {message: detail || notice.dataset.failed, retry: true};
        }
    }

    _showAreaNotice(answer) {
        const el = document.getElementById('grMapAreaNotice');
        if (!el) return;
        el.hidden = !answer;
        if (!answer) return;
        document.getElementById('grMapAreaNoticeMsg').textContent = answer.message;
        document.getElementById('grMapAreaRetry').hidden = !answer.retry;
    }

    // ── Raster layer (WeatherLayers PNG) ───────────────────────────────────

    // The texture is georeferenced by the item's own bounds — the collection
    // extent is a coincidental match for ingested items and plain wrong for
    // anything else (a derived collection with no extent used to fall back to
    // the whole world, stretching the overlay across the map).
    _rasterBounds() {
        const item = this.config.itemBounds;
        if (item?.length === 4) return item;
        return this.edrData?.extent?.spatial?.bbox?.[0] || [-180, -90, 180, 90];
    }

    _showNoVisual(visible) {
        const el = document.getElementById('grMapNoVisual');
        if (el) el.style.display = visible ? 'flex' : 'none';
    }

    async _loadRasterLayer() {
        if (!this.deckOverlay || !this.currentVarSlug) return;

        const param = this.parameterNames[this.currentVarSlug];
        const xg = param?.['x-georiva'] || {};
        // The map is coloured code by code from the style's colour table, the
        // one Titiler colours tiles with (#785); the legend draws `legend`
        // (#790). A code decodes back into a value over the variable's own
        // range (ADR 0022 §4), never the stops' span.
        const imageUnscale = xg.image_unscale;
        const layerPalette = GeoRivaColourTable.layerPalette(xg.colour_table);
        const units = param?.unit?.symbol || '';

        this.rasterVarSlug = this.currentVarSlug;
        this.currentImageUnscale = imageUnscale;
        // The curve a code decodes through (#787).
        this.currentEncoding = xg.encoding;
        this.currentUnits = units;
        this._clearRasterLayer();
        this._showNoVisual(false);

        // Titiler's on-demand encoded texture (ADR 0021), injected
        // server-side — never rebuilt from the URL grammar here.
        const url = this.config.textureUrls?.[this.currentVarSlug];
        if (!url) {
            this._hideLegend();
            this._showNoVisual(true);
            return;
        }

        const request = this.layerRequest;
        try {
            const image = await WeatherLayers.loadTextureData(url);
            // Another layer was asked for meanwhile: this one would be drawn under or over it.
            if (request !== this.layerRequest) return;
            const opacity = parseInt(document.getElementById('grOpacitySlider').value, 10) / 100;
            const bbox = this._rasterBounds();

            this.currentRasterLayer = new WeatherLayers.RasterLayer({
                id: 'georiva-raster',
                image,
                bounds: [bbox[0], bbox[1], bbox[2], bbox[3]],
                imageSmoothing: true,
                imageInterpolation: 'LINEAR',
                imageUnscale: GeoRivaColourTable.LAYER_UNSCALE,
                palette: layerPalette,
                opacity,
                visible: true,
                pickable: true,
                beforeId: this._labelAnchorId(),
            });

            this.deckOverlay.setProps({layers: [this.currentRasterLayer]});
            this._initTooltip(units);
            this._updateLegend(param, xg);
        } catch (err) {
            if (request !== this.layerRequest) return;
            console.error('WeatherLayers load failed:', url, err);
            this._clearRasterLayer();
            this._hideLegend();
            this._showNoVisual(true);
        }
    }

    _clearRasterLayer() {
        this.currentRasterLayer = null;
        if (this.deckOverlay) this.deckOverlay.setProps({layers: []});
    }

    // ── Boundary choropleth layer (Martin vector tiles) ────────────────────

    // Django hands us the tile URL with the org/catalog/collection triple
    // already on it — the tile servers have no Host to resolve one from, so
    // which organisation's rows a tile shows is never decided here. Only the
    // parameters the user drives are appended, and the version of what the tiles
    // are drawn from, so one cached before that changed is not shown.
    _buildMartinTileUrl(level, version) {
        const params = new URLSearchParams({
            variable: this.currentVarSlug,
            time: this.config.itemTime,
            admin_level: level,
            v: version,
        });
        if (this.config.referenceTime) params.set('reference_time', this.config.referenceTime);
        return `${this.config.martinBoundaryStatsUrl}&${params.toString()}`;
    }

    // The area map's colours as a MapLibre expression over the statistic shown.
    // The stops are the server's (#991); two may share a value, a class's edge,
    // where MapLibre wants them strictly ascending: the second then starts just
    // above it, so the value itself keeps the first one's colour.
    _buildAreaColorExpression(statistic, stops) {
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

    _loadBoundaryLayer(areaMap) {
        if (!this.activeLevel) return;

        this._removeBoundaryLayer();
        this._showNoVisual(false);
        this.areaMap = areaMap;

        const {BOUNDARY_SOURCE, BOUNDARY_FILL, BOUNDARY_LINE, BOUNDARY_HOVER} = ItemDetailMap;
        const tileUrl = this._buildMartinTileUrl(this.activeLevel, areaMap.version);
        // A tile carries no property for a value an area does not have, so an
        // area without one is in no layer: not drawn, outlined or hovered.
        const filter = ['has', areaMap.statistic];

        this.map.addSource(BOUNDARY_SOURCE, {
            type: 'vector',
            tiles: [tileUrl],
            minzoom: 0,
            maxzoom: 14,
            promoteId: {boundary_stats: 'boundary_id'},
        });

        const beforeId = this._labelAnchorId();

        this.map.addLayer({
            id: BOUNDARY_FILL,
            type: 'fill',
            source: BOUNDARY_SOURCE,
            'source-layer': 'boundary_stats',
            filter,
            paint: {
                'fill-color': this._buildAreaColorExpression(areaMap.statistic, areaMap.stops),
                'fill-opacity': ['case', ['boolean', ['feature-state', 'hovered'], false], 0.85, 0.65],
            },
        }, beforeId);

        this.map.addLayer({
            id: BOUNDARY_LINE,
            type: 'line',
            source: BOUNDARY_SOURCE,
            'source-layer': 'boundary_stats',
            filter,
            paint: {'line-color': 'rgba(255,255,255,0.4)', 'line-width': 0.75},
        }, beforeId);

        this.map.addLayer({
            id: BOUNDARY_HOVER,
            type: 'line',
            source: BOUNDARY_SOURCE,
            'source-layer': 'boundary_stats',
            filter,
            paint: {
                'line-color': 'rgba(255,255,255,0.9)',
                'line-width': ['case', ['boolean', ['feature-state', 'hovered'], false], 2, 0],
            },
        }, beforeId);

        this._setupBoundaryTooltip();
        this._drawLegend(areaMap.legend.title, areaMap.unit, areaMap.legend, areaMap.legend.note);
    }

    _removeBoundaryLayer() {
        const {BOUNDARY_SOURCE, BOUNDARY_FILL, BOUNDARY_LINE, BOUNDARY_HOVER} = ItemDetailMap;
        [BOUNDARY_HOVER, BOUNDARY_LINE, BOUNDARY_FILL].forEach(id => {
            if (this.map.getLayer(id)) this.map.removeLayer(id);
        });
        if (this.map.getSource(BOUNDARY_SOURCE)) this.map.removeSource(BOUNDARY_SOURCE);
        this._removeBoundaryTooltip();
    }

    // ── Boundary hover tooltip ─────────────────────────────────────────────

    _setupBoundaryTooltip() {
        this.map.on('mousemove', ItemDetailMap.BOUNDARY_FILL, this._onBoundaryHover);
        this.map.on('mouseleave', ItemDetailMap.BOUNDARY_FILL, this._onBoundaryLeave);
    }

    _removeBoundaryTooltip() {
        this.map.off('mousemove', ItemDetailMap.BOUNDARY_FILL, this._onBoundaryHover);
        this.map.off('mouseleave', ItemDetailMap.BOUNDARY_FILL, this._onBoundaryLeave);
        if (this.boundaryTooltipEl) this.boundaryTooltipEl.hidden = true;
        if (this.hoveredBoundaryId !== null && this.map.getSource(ItemDetailMap.BOUNDARY_SOURCE)) {
            this.map.setFeatureState(
                {source: ItemDetailMap.BOUNDARY_SOURCE, sourceLayer: 'boundary_stats', id: this.hoveredBoundaryId},
                {hovered: false}
            );
        }
        this.hoveredBoundaryId = null;
    }

    _handleBoundaryHover(e) {
        if (!e.features?.length) return;
        this.map.getCanvas().style.cursor = 'pointer';

        const feature = e.features[0];
        const props = feature.properties;

        if (this.hoveredBoundaryId !== null) {
            try {
                this.map.setFeatureState(
                    {source: ItemDetailMap.BOUNDARY_SOURCE, sourceLayer: 'boundary_stats', id: this.hoveredBoundaryId},
                    {hovered: false}
                );
            } catch (_) {
            }
        }
        this.hoveredBoundaryId = feature.id;
        if (this.hoveredBoundaryId != null) {
            this.map.setFeatureState(
                {source: ItemDetailMap.BOUNDARY_SOURCE, sourceLayer: 'boundary_stats', id: this.hoveredBoundaryId},
                {hovered: true}
            );
        }

        if (this.boundaryTooltipEl && this.areaMap) {
            this._fillBoundaryTooltip(props);
            this.boundaryTooltipEl.hidden = false;
            this.boundaryTooltipEl.style.left = `${e.point.x + 12}px`;
            this.boundaryTooltipEl.style.top = `${e.point.y - 10}px`;
        }
    }

    /** The area's name, the statistic the map shows, then the others of mean, min and max, in the served unit. */
    _fillBoundaryTooltip(props) {
        const {statistic, statistic_label: label, unit} = this.areaMap;
        const set = (part, text) => {
            this.boundaryTooltipEl.querySelector(`[data-part="${part}"]`).textContent = text;
        };
        const value = key => (props[key] != null ? `${Number(props[key]).toFixed(2)} ${unit}`.trim() : '—');

        set('name', props.name_3 || props.name_2 || props.name_1 || props.name_0 || '—');
        set('label', label);
        set('shown', value(statistic));
        ['mean', 'min', 'max'].forEach(key => {
            set(key, value(key));
            this.boundaryTooltipEl.querySelector(`[data-part="${key}"]`).parentElement.hidden = key === statistic;
        });
    }

    _handleBoundaryLeave() {
        this.map.getCanvas().style.cursor = '';
        if (this.hoveredBoundaryId !== null && this.map.getSource(ItemDetailMap.BOUNDARY_SOURCE)) {
            try {
                this.map.setFeatureState(
                    {source: ItemDetailMap.BOUNDARY_SOURCE, sourceLayer: 'boundary_stats', id: this.hoveredBoundaryId},
                    {hovered: false}
                );
            } catch (_) {
            }
        }
        this.hoveredBoundaryId = null;
        if (this.boundaryTooltipEl) this.boundaryTooltipEl.hidden = true;
    }

    // ── WeatherLayers raster tooltip ───────────────────────────────────────

    _initTooltip(units) {
        this._removeTooltip();
        this.tooltipControl = new WeatherLayers.TooltipControl({
            followCursor: true,
            unitFormat: {unit: units || ''},
        });
        this.deckgl.setProps({
            onLoad: () => {
                const canvas = this.deckgl.getCanvas();
                if (canvas) this.tooltipControl.addTo(canvas.parentElement);
            },
            onHover: event => {
                // The layer picks a code; the readout shows the served value it stands for.
                const decoded = GeoRivaColourTable.decodePick(event, this.currentImageUnscale, this.currentEncoding);
                this.tooltipControl.updatePickingInfo(decoded);
                this.lastPickInfo = decoded;
            },
        });
        this.deckgl.props.onLoad();
    }

    _removeTooltip() {
        if (this.tooltipControl) {
            try {
                this.tooltipControl.remove();
            } catch (_) {
            }
            this.tooltipControl = null;
        }
    }

    // ── Legend ─────────────────────────────────────────────────────────────

    // Laid out on the server like the map (#790): a continuous style along the
    // encoding curve, a stepped one as equal blocks, arrows on clamped ends.
    _updateLegend(param, xg) {
        this._drawLegend(param?.label || this.currentVarSlug, param?.unit?.symbol || '', xg.legend);
    }

    // The one legend on the map: the raster's or the areas', whichever is drawn.
    _drawLegend(title, units, legend, note = '') {
        document.getElementById('grLegend').style.display = 'block';
        document.getElementById('grLegendTitle').textContent = title;
        document.getElementById('grLegendUnits').textContent = units;
        const noteEl = document.getElementById('grLegendNote');
        noteEl.textContent = note;
        noteEl.hidden = !note;
        GeoRivaLegend.render(document.getElementById('grLegendScale'), legend);
    }

    _hideLegend() {
        document.getElementById('grLegend').style.display = 'none';
    }

    _setupLegendToggle() {
        const legend = document.getElementById('grLegend');
        const header = document.getElementById('grLegendHeader');
        if (!legend || !header) return;

        if (window.matchMedia('(max-width: 768px)').matches) {
            legend.classList.add('is-collapsed');
        }

        header.addEventListener('click', () => legend.classList.toggle('is-collapsed'));
    }

    // ── Layer mode switcher ────────────────────────────────────────────────

    _setupLayerSwitcher() {
        document.querySelectorAll('.gr-map-layer-btn').forEach(btn => {
            btn.addEventListener('click', async () => {
                const mode = btn.dataset.mode;
                if (mode === this.layerMode) return;
                this._setLayerMode(mode);
                await this._applyLayerMode();
            });
        });
        document.getElementById('grMapAreaRetry')?.addEventListener('click', async () => {
            this._setLayerMode('boundaries');
            await this._applyLayerMode();
        });
    }

    // Move the switcher to a mode without going through a click — used when
    // the variable changes under us and boundaries stop being an option.
    _setLayerMode(mode) {
        this.layerMode = mode;
        document.querySelectorAll('.gr-map-layer-btn').forEach(b => {
            b.classList.toggle('is-active', b.dataset.mode === mode);
        });
        const levelSel = document.getElementById('grLevelSelector');
        if (levelSel) levelSel.style.display = mode === 'raster' ? 'none' : 'block';
    }

    // ── Boundary control availability ──────────────────────────────────────

    /** The levels offered for the variable on screen: the collection's, if it has an asset they can come from. */
    _availableLevels() {
        return this.config.boundaryAssetsByVariable?.[this.currentVarSlug] ? this.config.boundaryStatsLevels : [];
    }

    /**
     * Point the Boundaries control at what the current variable can have:
     * hide it where its statistics cannot be computed, and fall back to raster rather than strand the user on a mode that can
     * only render an empty map.
     */
    _syncBoundaryControls() {
        const levels = this._availableLevels();

        const switcher = document.getElementById('grLayerSwitcher');
        if (switcher) switcher.style.display = levels.length ? '' : 'none';

        document.querySelectorAll('.gr-map-level-pill').forEach(pill => {
            pill.style.display = levels.includes(parseInt(pill.dataset.level, 10)) ? '' : 'none';
        });

        if (!levels.length) {
            this.activeLevel = null;
            if (this.layerMode !== 'raster') this._setLayerMode('raster');
            return;
        }

        if (!levels.includes(this.activeLevel)) this.activeLevel = levels[0];

        document.querySelectorAll('.gr-map-level-pill').forEach(pill => {
            pill.classList.toggle('is-active', parseInt(pill.dataset.level, 10) === this.activeLevel);
        });
    }

    // ── Level selector ─────────────────────────────────────────────────────

    _setupLevelSelector() {
        document.querySelectorAll('.gr-map-level-pill').forEach(pill => {
            pill.addEventListener('click', async () => {
                const level = parseInt(pill.dataset.level, 10);
                if (level === this.activeLevel) return;
                this.activeLevel = level;

                document.querySelectorAll('.gr-map-level-pill').forEach(p => p.classList.remove('is-active'));
                pill.classList.add('is-active');

                if (this.layerMode !== 'raster') await this._applyLayerMode();
            });
        });
    }

    // ── Variable buttons ───────────────────────────────────────────────────

    _setupVariableButtons() {
        document.querySelectorAll('.gr-map-var-btn').forEach(btn => {
            btn.addEventListener('click', async () => {
                const slug = btn.dataset.variableSlug;
                if (slug === this.currentVarSlug) return;

                document.querySelectorAll('.gr-map-var-btn').forEach(b => b.classList.remove('gr-map-var-btn--active'));
                btn.classList.add('gr-map-var-btn--active');
                this.currentVarSlug = slug;
                document.dispatchEvent(new CustomEvent('gr:variable-change', {detail: {slug}}));

                const url = new URL(window.location.href);
                url.searchParams.set('variable', slug);
                history.replaceState(null, '', url.toString());

                this._syncBoundaryControls();
                await this._applyLayerMode();

                if (this.tsPoint) await this._fetchAndRenderTimeseries(this.tsPoint.lat, this.tsPoint.lng);
            });
        });
    }

    // ── Opacity slider ─────────────────────────────────────────────────────

    _setupOpacitySlider() {
        const slider = document.getElementById('grOpacitySlider');
        slider.addEventListener('input', async () => {
            document.getElementById('grOpacityVal').textContent = `${slider.value}%`;
            if (this.layerMode !== 'boundaries') await this._loadRasterLayer();
        });
    }

    // ── Map controls: toolbar, settings panel, readout ─────────────────────

    _setupMapControls() {
        const panel = document.getElementById('grMapSettings');
        const settingsBtn = document.getElementById('grSettingsBtn');

        const setPanel = open => {
            panel.hidden = !open;
            settingsBtn.setAttribute('aria-expanded', String(open));
            settingsBtn.classList.toggle('is-active', open);
        };

        document.getElementById('grZoomIn').addEventListener('click', () => this.map.zoomIn());
        document.getElementById('grZoomOut').addEventListener('click', () => this.map.zoomOut());

        settingsBtn.addEventListener('click', e => {
            e.stopPropagation();
            setPanel(panel.hidden);
        });
        document.getElementById('grSettingsClose').addEventListener('click', () => setPanel(false));
        panel.addEventListener('click', e => e.stopPropagation());
        document.addEventListener('click', () => setPanel(false));
        document.addEventListener('keydown', e => {
            if (e.key === 'Escape') setPanel(false);
        });

        // Each switch flips one group of the basemap style and mirrors the state.
        [
            ['grLabelsToggle', 'labelsVisible'],
            ['grBoundariesToggle', 'boundariesVisible'],
        ].forEach(([id, key]) => {
            const btn = document.getElementById(id);
            btn.addEventListener('click', () => {
                this[key] = !this[key];
                btn.classList.toggle('is-on', this[key]);
                btn.setAttribute('aria-checked', String(this[key]));
                this._applyBasemapGroups();
            });
        });

        const styleBtns = document.querySelectorAll('.gr-map-style-tile');
        styleBtns.forEach(btn => {
            btn.addEventListener('click', () => {
                const bm = btn.dataset.basemap;
                if (bm === this.currentBasemap) return;

                styleBtns.forEach(b => b.classList.toggle('is-active', b === btn));
                this._updateTheme(bm);
                this._switchBasemap(bm);
            });
        });
    }

    _updateZoomReadout() {
        const el = document.getElementById('grMapZoom');
        if (el) el.textContent = `zoom: ${this.map.getZoom().toFixed(2)}`;
    }

    // The basemap, its political boundaries and its labels are layer groups in
    // one style, so every change here only flips visibility. Nothing is
    // reloaded, which is why deck's raster and the zonal-stats choropleth stay
    // where they are.
    _switchBasemap(bm) {
        this.currentBasemap = bm;
        this._applyBasemapGroups();
    }

    _applyBasemapGroups() {
        GeoRivaBasemap.apply(this.map, {
            basemap: this.currentBasemap,
            labels: this.labelsVisible,
            boundaries: this.boundariesVisible,
        });
    }

    // Data layers insert before this layer, which sits between the basemap and
    // the boundaries and labels: data above the one, both above the data.
    _labelAnchorId() {
        return GeoRivaBasemap.anchorId;
    }

    // ── Theme (dark / light basemap) ───────────────────────────────────────

    _updateTheme(bm) {
        const canvas = document.getElementById('grMapCanvas');
        if (canvas) canvas.classList.toggle('gr-map-canvas--light', ItemDetailMap.LIGHT_BASEMAPS.has(bm));
    }

    // ── Loading indicator ──────────────────────────────────────────────────

    _showLoading(visible, {computing = false} = {}) {
        const el = document.getElementById('grMapLoading');
        if (!el) return;
        el.style.display = visible ? 'flex' : 'none';
        const msg = document.getElementById('grMapLoadingMsg');
        msg.textContent = computing ? msg.dataset.computing : msg.dataset.loading;
    }

    // ── Sidebar filter card toggles ────────────────────────────────────────

    _initFilterToggles() {
        document.querySelectorAll('[data-filter-toggle]').forEach(header => {
            header.addEventListener('click', () => {
                const panel = document.getElementById(header.dataset.filterToggle);
                if (panel) panel.classList.toggle('is-open');
            });
        });
    }

    // ── Point timeseries analysis ──────────────────────────────────────────

    _setupMapClickAnalysis() {
        this.map.on('click', e => {
            if (this.layerMode !== 'raster') return;

            const lat = e.lngLat.lat;
            const lng = e.lngLat.lng;

            // Prefer stored hover info (desktop); fall back to pickObject (touch)
            // (already decoded from its code, see _initTooltip).
            let value = this.lastPickInfo?.raster?.value ?? null;
            if (value == null) {
                const pick = this.deckgl.pickObject({x: e.point.x, y: e.point.y, radius: 2});
                value = GeoRivaColourTable.decodePick(pick, this.currentImageUnscale, this.currentEncoding)?.raster?.value ?? null;
            }

            const units = this.parameterNames[this.currentVarSlug]?.unit?.symbol || '';
            this._showClickPopup(lat, lng, value, units);
        });
    }

    _showClickPopup(lat, lng, value, units) {
        if (this.currentPopup) this.currentPopup.remove();

        const valStr = value != null
            ? `${Number(value).toFixed(2)}${units ? ' ' + units : ''}`
            : '—';

        const html = `
            <div class="gr-ts-popup">
                <div class="gr-ts-popup-row">
                    <span class="gr-ts-popup-label">Lat</span>
                    <span class="gr-ts-popup-val">${lat.toFixed(4)}</span>
                </div>
                <div class="gr-ts-popup-row">
                    <span class="gr-ts-popup-label">Lon</span>
                    <span class="gr-ts-popup-val">${lng.toFixed(4)}</span>
                </div>
                <div class="gr-ts-popup-row">
                    <span class="gr-ts-popup-label">Value</span>
                    <span class="gr-ts-popup-val">${valStr}</span>
                </div>
                <button class="gr-ts-popup-btn" id="grTsAnalyzeBtn" type="button">
                    <i class="bi bi-graph-up"></i> Analyze
                </button>
            </div>
        `;

        this.currentPopup = new maplibregl.Popup({
            closeButton: true,
            closeOnClick: false,
            maxWidth: '200px',
            className: 'gr-map-popup',
        })
            .setLngLat([lng, lat])
            .setHTML(html)
            .addTo(this.map);

        setTimeout(() => {
            const btn = document.getElementById('grTsAnalyzeBtn');
            if (btn) {
                btn.addEventListener('click', () => {
                    this.currentPopup.remove();
                    this.currentPopup = null;
                    this._runAnalysis(lat, lng);
                });
            }
        }, 0);
    }

    _runAnalysis(lat, lng) {
        this.tsPoint = {lat, lng};

        if (this.tsMarker) this.tsMarker.remove();
        this.tsMarker = new maplibregl.Marker({color: '#00c9b1'})
            .setLngLat([lng, lat])
            .addTo(this.map);

        this._fetchAndRenderTimeseries(lat, lng);
    }

    _setupTsRunToggle() {
        if (!this.tsRunToggle) return;
        this.tsRunToggle.addEventListener('click', e => {
            const btn = e.target.closest('[data-ts-run]');
            if (!btn || btn.getAttribute('aria-pressed') === 'true') return;
            this.tsRunToggle.querySelectorAll('[data-ts-run]').forEach(b => {
                b.setAttribute('aria-pressed', String(b === btn));
            });
            this.tsRun = btn.dataset.tsRun;
            if (this.tsPoint) this._fetchAndRenderTimeseries(this.tsPoint.lat, this.tsPoint.lng);
        });
    }

    // Which run the chart shows: the one the API names, or, with no run
    // selected on a forecast item, newest-run-wins across runs.
    _showChartedRun(referenceTime) {
        const el = document.getElementById('grTsRunCharted');
        if (referenceTime) {
            const d = new Date(referenceTime);
            const MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
            const pad = n => String(n).padStart(2, '0');
            el.textContent = `Run: ${pad(d.getUTCDate())} ${MONTHS[d.getUTCMonth()]} ${d.getUTCFullYear()} `
                + `${pad(d.getUTCHours())}:${pad(d.getUTCMinutes())} UTC`;
            el.hidden = false;
        } else if (this.tsRunToggle) {
            el.textContent = 'Newest run for each valid time';
            el.hidden = false;
        } else {
            el.hidden = true;
        }
    }

    // The API's own reason: `detail`, or the first message of a 400's field errors.
    async _apiErrorDetail(res) {
        try {
            const body = await res.json();
            if (typeof body?.detail === 'string') return body.detail;
            return Object.values(body ?? {}).flat().find(m => typeof m === 'string') ?? null;
        } catch {
            return null;
        }
    }

    async _fetchAndRenderTimeseries(lat, lng) {
        const panel = document.getElementById('grTimeseriesPanel');
        const loading = document.getElementById('grTsLoading');
        const chartEl = document.getElementById('grTsChart');
        const errEl = document.getElementById('grTsError');

        panel.style.display = 'block';
        loading.style.display = 'flex';
        chartEl.style.visibility = 'hidden';
        errEl.style.display = 'none';
        document.getElementById('grTsRunCharted').hidden = true;
        // A toggle pressed while a request is in flight: only the newest answers.
        const request = ++this.tsRequest;

        const param = this.parameterNames[this.currentVarSlug];
        document.getElementById('grTsVarName').textContent = param?.label || this.currentVarSlug;
        document.getElementById('grTsCoords').textContent = `${lat.toFixed(4)}, ${lng.toFixed(4)}`;

        const variable = `${this.config.catalogSlug}/${this.config.collectionSlug}/${this.currentVarSlug}`;
        const url = new URL('/api/analysis/timeseries/point/', window.location.origin);
        url.searchParams.set('variable', variable);
        url.searchParams.set('lat', lat);
        url.searchParams.set('lon', lng);
        if (this.tsRun) url.searchParams.set('reference_time', this.tsRun);

        let detail = null;
        try {
            const res = await fetch(url.toString());
            if (!res.ok) {
                detail = await this._apiErrorDetail(res);
                throw new Error(`HTTP ${res.status}`);
            }
            const data = await res.json();
            if (request !== this.tsRequest) return;

            loading.style.display = 'none';
            chartEl.style.visibility = 'visible';
            this._renderTimeseriesChart(data);
            this._showChartedRun(data.reference_time);

            panel.scrollIntoView({behavior: 'smooth', block: 'start'});
        } catch (err) {
            if (request !== this.tsRequest) return;
            console.error('Timeseries fetch failed:', err);
            document.getElementById('grTsErrorMsg').textContent = detail || 'Failed to load timeseries data.';
            loading.style.display = 'none';
            chartEl.style.visibility = 'hidden';
            errEl.style.display = 'flex';
        }
    }

    // The chart's neutrals come from the page's --gr-* tokens, so it follows the
    // visitor's light or dark scheme like the rest of the page (#890).
    _chartColours() {
        const css = getComputedStyle(document.documentElement);
        const token = name => css.getPropertyValue(name).trim();
        return {
            surface: token('--gr-light'),
            text: token('--gr-text-1'),
            label: token('--gr-text-2'),
            muted: token('--gr-text-3'),
            axis: token('--gr-light-border-2'),
            grid: token('--gr-light-border'),
        };
    }

    _renderTimeseriesChart(responseData) {
        const chartEl = document.getElementById('grTsChart');

        if (!this.tsChart) {
            this.tsChart = echarts.init(chartEl);
        }
        if (!this._schemeQuery) {
            // Redraw an open chart when the visitor's scheme changes under it.
            this._schemeQuery = window.matchMedia('(prefers-color-scheme: dark)');
            this._schemeQuery.addEventListener('change', () => {
                if (this.tsChart && this._tsData) this._renderTimeseriesChart(this._tsData);
            });
        }
        this._tsData = responseData;
        const c = this._chartColours();

        const units = responseData.units || '';
        const seriesData = (responseData.data || []).map(d => [d.time, d.value]);
        const MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];

        this.tsChart.setOption({
            backgroundColor: 'transparent',
            grid: {left: '72px', right: '24px', top: '36px', bottom: '48px'},
            tooltip: {
                trigger: 'axis',
                backgroundColor: c.surface,
                borderColor: c.axis,
                textStyle: {color: c.text},
                formatter: params => {
                    const p = params[0];
                    if (!p) return '';
                    const d = new Date(p.axisValue);
                    const label = `${d.getUTCDate()} ${MONTHS[d.getUTCMonth()]} ${d.getUTCFullYear()}`;
                    const val = p.value[1] != null
                        ? `${Number(p.value[1]).toFixed(2)}${units ? ' ' + units : ''}`
                        : '—';
                    return `${label}<br/><strong>${val}</strong>`;
                },
            },
            xAxis: {
                type: 'time',
                axisLine: {lineStyle: {color: c.axis}},
                axisTick: {lineStyle: {color: c.axis}},
                axisLabel: {
                    fontSize: 11,
                    color: c.label,
                    formatter: value => {
                        const d = new Date(value);
                        return `${MONTHS[d.getUTCMonth()]} ${d.getUTCFullYear()}`;
                    },
                },
            },
            yAxis: {
                type: 'value',
                name: units,
                nameLocation: 'end',
                nameGap: 8,
                nameTextStyle: {fontSize: 11, color: c.muted},
                axisLabel: {fontSize: 11, color: c.label},
                splitLine: {lineStyle: {color: c.grid}},
            },
            series: [{
                type: 'line',
                data: seriesData,
                connectNulls: true,
                symbol: 'none',
                lineStyle: {color: '#00c9b1', width: 2},
                markLine: {
                    silent: true,
                    animation: false,
                    symbol: ['none', 'none'],
                    data: [{
                        xAxis: this.config.itemTime,
                        label: {formatter: 'Selected', position: 'insideEndTop', color: '#00c9b1', fontSize: 11},
                        lineStyle: {color: '#00c9b1', width: 2, type: 'dashed'},
                    }],
                },
            }],
        }, true);
    }

    _closeTsPanel() {
        document.getElementById('grTimeseriesPanel').style.display = 'none';
        if (this.tsMarker) {
            this.tsMarker.remove();
            this.tsMarker = null;
        }
        if (this.tsChart) {
            this.tsChart.dispose();
            this.tsChart = null;
        }
        this._tsData = null;
        this.tsRequest++;  // an answer still in flight no longer draws
        if (this.currentPopup) {
            this.currentPopup.remove();
            this.currentPopup = null;
        }
        this.tsPoint = null;
    }
}

// ── Boot ───────────────────────────────────────────────────────────────────

new ItemDetailMap(JSON.parse(document.getElementById('grItemConfig').textContent));
