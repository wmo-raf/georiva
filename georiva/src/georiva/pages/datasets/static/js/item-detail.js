'use strict';

class ItemDetailMap {

    // ── Constants ──────────────────────────────────────────────────────────

    static LIGHT_BASEMAPS = new Set(['light']);
    static MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
    static DAY_MS = 24 * 60 * 60 * 1000;
    // A finger, with no pointer to hover with.
    static TOUCH = '(hover: none) and (pointer: coarse)';
    // The page in one column.
    static NARROW = '(max-width: 768px)';
    // Where nothing may open over the map: too little of it is left, or a finger hides it (#1110).
    // georiva-map.css shows the full-screen button under the same query.
    static COMPACT = `${ItemDetailMap.NARROW}, ${ItemDetailMap.TOUCH}`;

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

        // The areas drawn, once the map has loaded (area_map.js).
        this.areaLayer = null;
        // The Shapes document drawn (shapes.js, ADR 0067), or null.
        this.shapes = null;
        this.lastPickInfo = null;

        // The view is the viewer's once they have moved the map, and once the
        // first areas have been drawn: only "Zoom to data" moves it then (#1011).
        this.viewerMovedMap = false;
        this.openedOnData = false;
        this.openedOnAreas = false;

        // What was tapped, and full screen (#1110)
        this.tapMarker = null;
        this.tappedPoint = null;
        this.legendWasFolded = false;
        this.madeInert = [];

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
            // The map is part of a long page: one finger scrolls past it, two move it.
            cooperativeGestures: ItemDetailMap.matches(ItemDetailMap.TOUCH),
            locale: {
                'CooperativeGesturesHandler.MobileHelpText': document.getElementById('grMap').dataset.gestures,
            },
        });

        // OpenFreeMap, OpenMapTiles and OpenStreetMap ask to be credited. The text
        // comes from the tile source itself. Bottom-left, under the legend: the
        // toolbar and readout own the bottom-right.
        this.map.addControl(
            new maplibregl.AttributionControl({compact: ItemDetailMap.matches(ItemDetailMap.COMPACT) || undefined}),
            'bottom-left',
        );

        this.map.on('mousemove', e => {
            const el = document.getElementById('grMapCoords');
            if (el) el.textContent = `${e.lngLat.lat.toFixed(4)}, ${e.lngLat.lng.toFixed(4)}`;
        });

        // A gesture or a key carries its event; a move this page makes has none.
        this.map.on('movestart', e => {
            if (e.originalEvent) this.viewerMovedMap = true;
        });

        this.map.on('zoom', () => this._updateZoomReadout());
        this._updateZoomReadout();

        this.map.on('load', () => this._onMapLoad());
    }

    async _onMapLoad() {
        this.deckOverlay = new deck.MapboxOverlay({interleaved: true, layers: []});
        this.map.addControl(this.deckOverlay);
        this.deckgl = await this._waitForDeck(() => this.deckOverlay._deck);

        this.areaLayer = this._newAreaLayer();

        if (ItemDetailMap.matches(ItemDetailMap.COMPACT)) this._foldAttribution();
        this._setupMapControls();
        this._setupFullScreen();
        this._setupOpacitySlider();
        this._setupVariableButtons();
        this._setupLayerSwitcher();
        this._setupLevelSelector();
        this._setupMapClickAnalysis();
        this._setupTapped();
        this._setupLegendToggle();
        this._updateTheme(this.currentBasemap);

        document.getElementById('grTsClose').addEventListener('click', () => this._closeTsPanel());
        this._setupTsRunToggle();
        window.addEventListener('resize', () => {
            if (this.tsChart) this.tsChart.resize();
        });

        await this._loadEdrMetadata();
    }

    /** Down to its button where it is compact: MapLibre opens it until the map is first moved. */
    _foldAttribution() {
        document.querySelector('#grMap .maplibregl-ctrl-attrib')?.classList.remove('maplibregl-compact-show');
    }

    static matches(query) {
        return window.matchMedia(query).matches;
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

        const extent = this._collectionExtent();
        if (extent) this._zoomTo(extent);
        this.openedOnData = true;

        await this._applyLayerMode();
    }

    // ── View ───────────────────────────────────────────────────────────────

    /** The collection's extent, else the item's; null when neither is known. */
    _collectionExtent() {
        const bbox = this.edrData?.extent?.spatial?.bbox?.[0] || this.config.itemBounds;
        return bbox?.length === 4 ? bbox : null;
    }

    /**
     * `bounds` cut at the poles. A global grid's cell edges reach half a cell past
     * them, and one recorded so stops the map: it refuses a latitude beyond 90 (#1084).
     */
    _withinPoles([west, south, east, north]) {
        return [west, Math.max(south, -90), east, Math.min(north, 90)];
    }

    _zoomTo(bounds) {
        const [west, south, east, north] = this._withinPoles(bounds);
        this.map.fitBounds([[west, south], [east, north]], {padding: 60, duration: 500});
    }

    /**
     * Zoom to what is drawn, not what was asked for: the areas, or else the
     * raster's opening view, which is the collection's extent.
     */
    _zoomToData() {
        const shapes = this.shapes && GeoRivaShapes.bounds(this.shapes);
        this._zoomTo(shapes || this.areaLayer.areaMap?.bounds || this._collectionExtent() || this._rasterBounds());
    }

    /**
     * Zoom to the areas the first time any are drawn, where they would be a
     * small patch of a view the viewer has not chosen.
     */
    _openOnAreas() {
        const bounds = this.areaLayer.areaMap?.bounds;
        // Before the page has opened on its data, that view would replace this one.
        if (this.openedOnAreas || !this.openedOnData || !bounds) return;
        if (this.map.isMoving()) {
            // Still on its way to the opening view: measured once there.
            this.map.once('moveend', () => this._openOnAreas());
            return;
        }
        this.openedOnAreas = true;
        if (!this.viewerMovedMap && this._shareOfView(bounds) < 0.5) this._zoomTo(bounds);
    }

    /**
     * How much of the map's width or height `bounds` spans, whichever is more, 0 to 1.
     * Not its surface: a tall country fitted to a wide map covers little of that.
     */
    _shareOfView([west, south, east, north]) {
        const {clientWidth: width, clientHeight: height} = this.map.getContainer();
        const topLeft = this.map.project([west, north]);
        const bottomRight = this.map.project([east, south]);
        const across = Math.min(bottomRight.x, width) - Math.max(topLeft.x, 0);
        const down = Math.min(bottomRight.y, height) - Math.max(topLeft.y, 0);
        // Out of view one way is out of view.
        if (across <= 0 || down <= 0) return 0;
        return Math.max(across / width, down / height);
    }

    // ── Layer mode orchestration ────────────────────────────────────────────

    async _applyLayerMode() {
        const request = ++this.layerRequest;
        this._hideTapped();
        this._showAreaNotice(null);
        this._showLoading(true);

        // Shapes are drawn by the page itself, never as a raster or by area (ADR 0067).
        if (this._shapesUrl()) {
            this._removeBoundaryLayer();
            await this._loadShapes(request);
            if (request === this.layerRequest) this._showLoading(false);
            return;
        }
        this._clearShapes();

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

    /** Have a variable's areas at a level computed, if they are not there yet, and what to draw them with. */
    _requestAreaStatistics(variableSlug, level) {
        const notice = document.getElementById('grMapAreaNotice');
        return GeoRivaAreaMap.request(
            '/api/analysis/area-statistics/',
            {asset: this.config.boundaryAssetsByVariable[variableSlug], level},
            {csrfToken: this.config.csrfToken, failed: notice.dataset.failed, noValues: notice.dataset.noValues},
        );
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

    // The texture is one variable's whole raster, laid over that raster's own
    // area: the item may hold others that cover more (#1074). The collection
    // extent is a coincidental match for ingested items and plain wrong for
    // anything else (a derived collection with no extent used to fall back to
    // the whole world, stretching the overlay across the map).
    _rasterBounds() {
        const texture = this.config.textureBounds?.[this.currentVarSlug];
        if (texture?.length === 4) return this._withinPoles(texture);
        const item = this.config.itemBounds;
        if (item?.length === 4) return this._withinPoles(item);
        return this._withinPoles(this.edrData?.extent?.spatial?.bbox?.[0] || [-180, -90, 180, 90]);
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
            this._showNoVisual(true);
            return;
        }

        const request = this.layerRequest;
        try {
            const image = await WeatherLayers.loadTextureData(url);
            // Another layer was asked for meanwhile: this one would be drawn under or over it.
            if (request !== this.layerRequest) return;
            const bbox = this._rasterBounds();

            this.rasterProps = {
                id: 'georiva-raster',
                image,
                bounds: [bbox[0], bbox[1], bbox[2], bbox[3]],
                imageSmoothing: true,
                imageInterpolation: 'LINEAR',
                imageUnscale: GeoRivaColourTable.LAYER_UNSCALE,
                palette: layerPalette,
                opacity: this._sliderOpacity(),
                visible: true,
                pickable: true,
                beforeId: this._labelAnchorId(),
            };
            this._drawRaster();
            this._initTooltip(units);
            this._updateLegend(param, xg);
        } catch (err) {
            if (request !== this.layerRequest) return;
            console.error('WeatherLayers load failed:', url, err);
            this._clearRasterLayer();
            this._showNoVisual(true);
        }
    }

    _drawRaster() {
        this.currentRasterLayer = new WeatherLayers.RasterLayer(this.rasterProps);
        this.deckOverlay.setProps({layers: [this.currentRasterLayer]});
    }

    // Its legend goes with it: the legend never describes what is not drawn.
    _clearRasterLayer() {
        if (this.currentRasterLayer) this._hideLegend();
        this.currentRasterLayer = null;
        if (this.deckOverlay) this.deckOverlay.setProps({layers: []});
    }

    // ── Shapes (a GeoJSON the page draws, ADR 0067) ────────────────────────

    _shapesUrl() {
        return this.config.shapesUrls?.[this.currentVarSlug];
    }

    async _loadShapes(request) {
        this._clearRasterLayer();
        this._removeTooltip();
        this.rasterVarSlug = null;
        this._showNoVisual(false);
        let data;
        try {
            data = await GeoRivaShapes.fetch(this._shapesUrl());
        } catch (err) {
            if (request !== this.layerRequest) return;
            console.error('Shapes could not be drawn:', err);
            this._clearShapes();
            this._showNoVisual(true);
            return;
        }
        // Another layer was asked for meanwhile.
        if (request !== this.layerRequest) return;
        GeoRivaShapes.draw(this.map, data, {beforeId: this._labelAnchorId(), opacity: this._sliderOpacity()});
        this.shapes = data;

        const button = document.querySelector(`.gr-map-var-btn[data-variable-slug="${this.currentVarSlug}"]`);
        document.getElementById('grLegend').style.display = 'block';
        document.getElementById('grLegendTitle').textContent = button?.dataset.variableName || this.currentVarSlug;
        // Each level says its own unit.
        document.getElementById('grLegendUnits').textContent = '';
        document.getElementById('grLegendNote').hidden = true;
        GeoRivaShapes.renderLegend(document.getElementById('grLegendScale'), data.features || []);
    }

    // Its legend goes with it, as the raster's does.
    _clearShapes() {
        if (!this.shapes) return;
        GeoRivaShapes.remove(this.map);
        this._hideLegend();
        this.shapes = null;
    }

    // ── Boundary choropleth layer (Martin vector tiles) ────────────────────

    _newAreaLayer() {
        return GeoRivaAreaMap.layer(this.map, {
            tooltip: document.getElementById('grBoundaryTooltip'),
            beforeId: this._labelAnchorId(),
            onTap: props => this._showTappedArea(props),
        });
    }

    _loadBoundaryLayer(areaMap) {
        if (!this.activeLevel) return;

        this._removeBoundaryLayer();
        this._showNoVisual(false);
        this.areaLayer.setOpacity(this._sliderOpacity());
        this.areaLayer.draw(areaMap, GeoRivaAreaMap.tileUrl(this.config.martinBoundaryStatsUrl, {
            variable: this.currentVarSlug,
            time: this.config.itemTime,
            referenceTime: this.config.referenceTime,
            level: this.activeLevel,
            version: areaMap.version,
        }));
        this._drawLegend(areaMap.legend.title, areaMap.unit, areaMap.legend, areaMap.legend.note);
        this._openOnAreas();
    }

    // As for the raster, whose legend stays when no areas were drawn.
    _removeBoundaryLayer() {
        if (this.areaLayer.areaMap) this._hideLegend();
        this.areaLayer.remove();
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
        if (switcher) switcher.hidden = !levels.length;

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
                this._showChosenVariable(btn.dataset.variableName);
                document.dispatchEvent(new CustomEvent('gr:variable-change', {detail: {slug}}));

                const url = new URL(window.location.href);
                url.searchParams.set('variable', slug);
                history.replaceState(null, '', url.toString());

                // Previous and Next open their item at the variable now on the map.
                document.querySelectorAll('.gr-item-nav a').forEach(link => {
                    const to = new URL(link.href);
                    to.searchParams.set('variable', slug);
                    link.href = to.toString();
                });

                this._syncBoundaryControls();
                // Shapes have no value at a point: no chart, and no popup offering one.
                if (this._shapesUrl()) this._closeTsPanel();
                await this._applyLayerMode();

                if (this.tsPoint) await this._fetchAndRenderTimeseries(this.tsPoint.lat, this.tsPoint.lng);
            });
        });
    }

    // ── Opacity slider ─────────────────────────────────────────────────────

    _sliderOpacity() {
        return parseInt(document.getElementById('grOpacitySlider').value, 10) / 100;
    }

    _setupOpacitySlider() {
        const slider = document.getElementById('grOpacitySlider');
        slider.addEventListener('input', () => {
            document.getElementById('grOpacityVal').textContent = `${slider.value}%`;
            const opacity = this._sliderOpacity();
            if (this.shapes) GeoRivaShapes.setOpacity(this.map, opacity);
            this.areaLayer.setOpacity(opacity);
            // Only drawn again, not loaded again: the slider is in the legend, which
            // goes while there is no raster. One still loading reads the slider itself.
            if (!this.currentRasterLayer) return;
            this.rasterProps.opacity = opacity;
            this._drawRaster();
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

        [
            ['grZoomIn', () => this.map.zoomIn()],
            ['grZoomOut', () => this.map.zoomOut()],
            ['grZoomToData', () => this._zoomToData()],
        ].forEach(([id, move]) => {
            document.getElementById(id).addEventListener('click', () => {
                this.viewerMovedMap = true;
                move();
            });
        });

        settingsBtn.addEventListener('click', e => {
            e.stopPropagation();
            setPanel(panel.hidden);
        });
        document.getElementById('grSettingsClose').addEventListener('click', () => setPanel(false));
        panel.addEventListener('click', e => e.stopPropagation());
        document.addEventListener('click', () => setPanel(false));
        document.addEventListener('keydown', e => {
            if (e.key !== 'Escape') return;
            if (panel.hidden) this._setFullScreen(false);
            else setPanel(false);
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

    // ── Full screen: our own overlay, as iPhones do not offer the browser's (#1110) ──

    _setupFullScreen() {
        document.getElementById('grFullOpen').addEventListener('click', () => this._setFullScreen(true));
        document.getElementById('grFullClose').addEventListener('click', () => this._setFullScreen(false));
    }

    /** Everything on the page but `el`, what holds it and what it holds. */
    _besides(el) {
        const parent = el.parentElement;
        if (!parent) return [];
        return [...[...parent.children].filter(child => child !== el), ...this._besides(parent)];
    }

    _setFullScreen(full) {
        const stage = document.getElementById('grMapStage');
        if (stage.classList.contains('is-full') === full) return;
        stage.classList.toggle('is-full', full);
        document.documentElement.classList.toggle('gr-map-is-full', full);
        if (full) {
            stage.setAttribute('role', 'dialog');
            stage.setAttribute('aria-modal', 'true');
            this.madeInert = this._besides(stage).filter(el => !el.inert);
        } else {
            stage.removeAttribute('role');
            stage.removeAttribute('aria-modal');
        }
        this.madeInert.forEach(el => { el.inert = full; });

        // There is no page to scroll past in full screen.
        if (full) this.map.cooperativeGestures.disable();
        else if (ItemDetailMap.matches(ItemDetailMap.TOUCH)) this.map.cooperativeGestures.enable();

        const legend = document.getElementById('grLegend').classList;
        if (full) this.legendWasFolded = legend.contains('is-collapsed');
        legend.toggle('is-collapsed', full || this.legendWasFolded);

        document.getElementById(full ? 'grFullClose' : 'grFullOpen').focus();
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
        const stage = document.getElementById('grMapStage');
        if (stage) stage.classList.toggle('gr-map-canvas--light', ItemDetailMap.LIGHT_BASEMAPS.has(bm));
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
                if (!panel) return;
                // A card with a state of its own on a narrow page keeps the two apart.
                if (panel.dataset.narrow && ItemDetailMap.matches(ItemDetailMap.NARROW)) {
                    panel.dataset.narrow = panel.dataset.narrow === 'open' ? 'closed' : 'open';
                } else {
                    panel.classList.toggle('is-open');
                }
            });
        });
    }

    /** Name the variable in the picker's header, and fold the picker off the map where it is above it. */
    _showChosenVariable(name) {
        const current = document.getElementById('grVariableCurrent');
        if (current) current.textContent = name;
        const picker = document.getElementById('map-filter-variables');
        if (picker) picker.dataset.narrow = 'closed';
    }

    // ── Point timeseries analysis ──────────────────────────────────────────

    _setupMapClickAnalysis() {
        this.map.on('click', e => {
            // Shapes have no value at a point to read.
            if (this.layerMode !== 'raster' || this._shapesUrl()) return;

            const lat = e.lngLat.lat;
            const lng = e.lngLat.lng;

            // Prefer stored hover info (already decoded from its code, see
            // _initTooltip); a finger hovers nowhere, so what is stored may be
            // of an earlier tap.
            const hovered = ItemDetailMap.matches(ItemDetailMap.TOUCH) ? null : this.lastPickInfo;
            let value = hovered?.raster?.value ?? null;
            if (value == null) {
                const pick = this.deckgl.pickObject({x: e.point.x, y: e.point.y, radius: 2});
                value = GeoRivaColourTable.decodePick(pick, this.currentImageUnscale, this.currentEncoding)?.raster?.value ?? null;
            }

            const units = this.parameterNames[this.currentVarSlug]?.unit?.symbol || '';
            this._showClickPopup(lat, lng, value, units);
        });
    }

    // Past the antimeridian the map repeats and its longitudes run on beyond 180.
    _wrapLongitude(lng) {
        return lng - 360 * Math.round(lng / 360);
    }

    _showClickPopup(lat, lng, value, units) {
        const valStr = value != null
            ? `${Number(value).toFixed(2)}${units ? ' ' + units : ''}`
            : '—';

        if (ItemDetailMap.matches(ItemDetailMap.COMPACT)) {
            this._showTappedPoint(lat, lng, valStr);
            return;
        }
        if (this.currentPopup) this.currentPopup.remove();

        const html = `
            <div class="gr-ts-popup">
                <div class="gr-ts-popup-row">
                    <span class="gr-ts-popup-label">Lat</span>
                    <span class="gr-ts-popup-val">${lat.toFixed(4)}</span>
                </div>
                <div class="gr-ts-popup-row">
                    <span class="gr-ts-popup-label">Lon</span>
                    <span class="gr-ts-popup-val">${this._wrapLongitude(lng).toFixed(4)}</span>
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

    // ── What was tapped, said under the map (#1110) ────────────────────────

    _setupTapped() {
        document.getElementById('grTappedClose').addEventListener('click', () => {
            this._hideTapped();
            this.areaLayer.outline(null);
        });
        document.getElementById('grTappedAnalyze').addEventListener('click', () => {
            const {lat, lng} = this.tappedPoint;
            this._hideTapped();
            // The chart is on the page.
            this._setFullScreen(false);
            this._runAnalysis(lat, lng);
        });
    }

    _showTappedPoint(lat, lng, value) {
        this._hideTapped();
        this.tappedPoint = {lat, lng};
        // Not the charted point's colour: that one may still be on the map.
        this.tapMarker = this._mark(lat, lng, '#f59e0b');
        document.getElementById('grTappedValue').textContent = value;
        document.getElementById('grTappedAt').textContent = `${lat.toFixed(4)}, ${this._wrapLongitude(lng).toFixed(4)}`;
        document.getElementById('grTappedPoint').hidden = false;
        this._openTapped();
    }

    /** The area of these properties; null, that no area is tapped any more. */
    _showTappedArea(props) {
        this._hideTapped();
        if (!props || !ItemDetailMap.matches(ItemDetailMap.COMPACT)) return;
        const box = document.getElementById('grTappedArea');
        GeoRivaAreaMap.describe(box, this.areaLayer.areaMap, props);
        box.hidden = false;
        this._openTapped();
    }

    _openTapped() {
        const strip = document.getElementById('grMapTapped');
        strip.hidden = false;
        strip.scrollIntoView({behavior: 'smooth', block: 'nearest'});
    }

    _hideTapped() {
        ['grMapTapped', 'grTappedPoint', 'grTappedArea'].forEach(id => {
            const el = document.getElementById(id);
            if (el) el.hidden = true;
        });
        this.tapMarker?.remove();
        this.tapMarker = null;
    }

    _mark(lat, lng, color) {
        return new maplibregl.Marker({color}).setLngLat([lng, lat]).addTo(this.map);
    }

    _runAnalysis(lat, lng) {
        this.tsPoint = {lat, lng};

        if (this.tsMarker) this.tsMarker.remove();
        this.tsMarker = this._mark(lat, lng, '#00c9b1');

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
            const pad = n => String(n).padStart(2, '0');
            el.textContent = `Run: ${pad(d.getUTCDate())} ${ItemDetailMap.MONTHS[d.getUTCMonth()]} ${d.getUTCFullYear()} `
                + `${pad(d.getUTCHours())}:${pad(d.getUTCMinutes())} UTC`;
            el.hidden = false;
        } else if (this.tsRunToggle) {
            el.textContent = 'Newest run for each valid time';
            el.hidden = false;
        } else {
            el.hidden = true;
        }
    }

    // Which period the chart covers, where the whole series was more than one request may read.
    _showNarrowedPeriod(period, data) {
        document.getElementById('grTsPeriod').hidden = !period;
        if (!period) return;
        const hours = this._isSubDaily(data);
        document.getElementById('grTsPeriodDates').textContent =
            `${this._timeLabel(period.time_start, hours)} – ${this._timeLabel(period.time_end, hours)}`;
    }

    // Whether the day alone does not tell the values apart. A single value has no
    // step to go by, so its own hour is what says.
    _isSubDaily(data) {
        const times = data.map(d => Date.parse(d.time));
        if (times.length === 1) return times[0] % ItemDetailMap.DAY_MS !== 0;
        return times.some((time, i) => i > 0 && time - times[i - 1] < ItemDetailMap.DAY_MS);
    }

    _hourLabel(d) {
        return `${String(d.getUTCHours()).padStart(2, '0')}:${String(d.getUTCMinutes()).padStart(2, '0')}`;
    }

    _timeLabel(time, hours) {
        const d = new Date(time);
        const day = `${d.getUTCDate()} ${ItemDetailMap.MONTHS[d.getUTCMonth()]} ${d.getUTCFullYear()}`;
        return hours ? `${day} ${this._hourLabel(d)} UTC` : day;
    }

    // As much of a tick's time as tells it from the ticks beside it. In a long
    // series the first of a month names the month and year.
    _axisLabel(time, spanMs) {
        const d = new Date(time);
        const month = ItemDetailMap.MONTHS[d.getUTCMonth()];
        const day = `${d.getUTCDate()} ${month}`;
        if (time % ItemDetailMap.DAY_MS !== 0) return `${day} ${this._hourLabel(d)}`;
        if (d.getUTCDate() === 1 && spanMs > 60 * ItemDetailMap.DAY_MS) return `${month} ${d.getUTCFullYear()}`;
        return day;
    }

    // The API's own reason: `detail`, or the first message of a 400's field errors.
    async _fetchAndRenderTimeseries(lat, lng) {
        const panel = document.getElementById('grTimeseriesPanel');
        const loading = document.getElementById('grTsLoading');
        const chartEl = document.getElementById('grTsChart');
        const errEl = document.getElementById('grTsError');

        panel.style.display = 'block';
        loading.style.display = 'flex';
        chartEl.style.visibility = 'hidden';
        errEl.style.display = 'none';
        chartEl.style.display = '';
        document.getElementById('grTsEmpty').hidden = true;
        document.getElementById('grTsRunCharted').hidden = true;
        document.getElementById('grTsPeriod').hidden = true;
        lng = this._wrapLongitude(lng);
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
        // A series of more steps than one request may read is narrowed to those nearest the item, not refused.
        url.searchParams.set('around', this.config.itemTime);

        let detail = null;
        try {
            const res = await fetch(url.toString());
            if (!res.ok) {
                detail = await GeoRivaAreaMap.errorDetail(res);
                throw new Error(`HTTP ${res.status}`);
            }
            const data = await res.json();
            if (request !== this.tsRequest) return;

            loading.style.display = 'none';
            if (data.data?.length) {
                chartEl.style.visibility = 'visible';
                this._renderTimeseriesChart(data);
            } else {
                this._disposeChart();
                chartEl.style.display = 'none';
                document.getElementById('grTsEmpty').hidden = false;
            }
            this._showChartedRun(data.reference_time);
            this._showNarrowedPeriod(data.narrowed_to, data.data || []);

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
        const values = responseData.data || [];
        const seriesData = values.map(d => [d.time, d.value]);
        const subDaily = this._isSubDaily(values);
        const spanMs = values.length ? Date.parse(values.at(-1).time) - Date.parse(values[0].time) : 0;

        this.tsChart.setOption({
            // Ticks at UTC midnights and months, as the labels are written: not the visitor's own.
            useUTC: true,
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
                    const label = this._timeLabel(p.axisValue, subDaily);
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
                    hideOverlap: true,
                    formatter: value => this._axisLabel(value, spanMs),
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
                // A line needs two values: one alone is a point.
                symbol: values.length === 1 ? 'circle' : 'none',
                symbolSize: 8,
                itemStyle: {color: '#00c9b1'},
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

    _disposeChart() {
        if (this.tsChart) {
            this.tsChart.dispose();
            this.tsChart = null;
        }
        this._tsData = null;
    }

    _closeTsPanel() {
        document.getElementById('grTimeseriesPanel').style.display = 'none';
        if (this.tsMarker) {
            this.tsMarker.remove();
            this.tsMarker = null;
        }
        this._disposeChart();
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
