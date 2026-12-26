/**
 * The admin's item preview: the item's assets as cards, the one being viewed on the map.
 *
 * What the page knows is on its elements: the map's own `data-` attributes, and each card's.
 */
(function async() {
    'use strict';

    const basemaps = {
        light: {name: 'Light'},
        dark: {name: 'Dark'}
    };

    // -----------------------------
    // State
    // -----------------------------
    let currentBasemap = 'light';
    let currentAsset = null;
    // What the shown layer's codes decode over, for the hover readout.
    let currentImageUnscale = null;
    let currentEncoding = null;
    let tooltipControl = null;


    let map = null;

    // deck overlay (MapLibre control)
    let deckOverlay = null;

    // layer reference (deck layer), and what it was made with
    let currentRasterLayer = null;
    let rasterProps = null;

    // Counts the layers asked for: one that arrives after another was asked for is not drawn.
    let layerRequest = 0;

    let defaultBounds = null;


    document.addEventListener('DOMContentLoaded', initializeMap);

    async function initializeMap() {
        const {basemapStyle, bounds} = document.getElementById('map').dataset;
        const [west, south, east, north] = JSON.parse(bounds || 'null') || [-180, -90, 180, 90];
        defaultBounds = [[west, south], [east, north]];

        const style = await GeoRivaBasemap.load(basemapStyle, {basemap: currentBasemap});

        map = new maplibregl.Map({
            container: 'map',
            style,
            bounds: defaultBounds,
            fitBoundsOptions: {padding: 40},
            attributionControl: true,
        });

        map.on('load', onMapLoad);

        setupControls();
        setupBasemapSelector();
        setupAssetCards();
        setupLayerInfo();
    }

    function waitForDeck(getDeck) {
        return new Promise(resolve => {
            function wait() {
                const deck = getDeck();
                if (deck && deck.getCanvas()) {
                    resolve(deck);
                } else {
                    setTimeout(wait, 100);
                }
            }

            wait();
        });
    }

    async function onMapLoad() {
        // Create and add interleaved deck overlay
        deckOverlay = new deck.MapboxOverlay({
            interleaved: true,
            layers: [],
        });

        map.addControl(deckOverlay);

        const deckgl = window.deckgl = await waitForDeck(() => deckOverlay._deck);

        // Initialize tooltip control
        initTooltipControl();

        // Auto-view first visual asset
        const firstVisual = document.querySelector('.geo-asset-card[data-visualizable="true"]');
        if (firstVisual) {
            viewAsset(firstVisual);
        }
    }

    function initTooltipControl() {

        // The unit is the viewed asset's: set as its layer is asked for.
        tooltipControl = new WeatherLayers.TooltipControl({followCursor: true, unitFormat: {unit: ''}});

        deckgl.setProps({
            onLoad: () => deckgl.getCanvas() && tooltipControl.addTo(deckgl.getCanvas().parentElement),
            onHover: (event) => {
                // The layer picks a code; the readout shows the value it stands for.
                tooltipControl.updatePickingInfo(GeoRivaColourTable.decodePick(event, currentImageUnscale, currentEncoding))
            }
        });

        deckgl.props.onLoad();

    }


    // -----------------------------
    // UI Controls
    // -----------------------------
    function setupControls() {
        // add navigation control. Zoom in,out
        const navControl = new maplibregl.NavigationControl({
            showCompass: false
        });
        map.addControl(navControl, 'top-right');
    }

    function fitToBounds() {
        if (currentAsset) {
            const b = parseBounds(currentAsset.dataset.assetBounds);
            map.fitBounds([[b[0], b[1]], [b[2], b[3]]], {padding: 40});
        } else {
            map.fitBounds(defaultBounds, {padding: 40});
        }
    }

    function setupBasemapSelector() {
        const basemapBtn = document.getElementById('basemapBtn');
        const basemapMenu = document.getElementById('basemapMenu');
        const basemapLabel = document.getElementById('basemapLabel');

        basemapBtn.addEventListener('click', (e) => {
            e.stopPropagation();
            basemapMenu.classList.toggle('open');
        });

        document.addEventListener('click', () => {
            basemapMenu.classList.remove('open');
        });

        document.querySelectorAll('.geo-basemap-option').forEach(option => {
            option.addEventListener('click', (e) => {
                e.stopPropagation();
                const newBasemap = option.dataset.basemap;
                if (newBasemap !== currentBasemap) {
                    document.querySelectorAll('.geo-basemap-option').forEach(o => o.classList.remove('active'));
                    option.classList.add('active');
                    basemapLabel.textContent = basemaps[newBasemap].name;

                    changeBasemap(newBasemap);
                    currentBasemap = newBasemap;
                }
                basemapMenu.classList.remove('open');
            });
        });
    }

    // The basemap is layer groups in one style, so a switch only flips
    // visibility: the deck raster stays exactly where it is.
    function changeBasemap(basemapKey) {
        GeoRivaBasemap.apply(map, {basemap: basemapKey});
    }

    function setupAssetCards() {
        document.querySelectorAll('.geo-asset-card').forEach(card => {
            card.addEventListener('click', function () {
                if (this.dataset.visualizable === 'true') {
                    viewAsset(this);
                }
            });
        });
    }

    function setupLayerInfo() {
        const opacitySlider = document.getElementById('opacitySlider');
        const opacityValue = document.getElementById('opacityValue');

        opacitySlider.addEventListener('input', () => {
            opacityValue.textContent = `${opacitySlider.value}%`;
            if (currentAsset && currentAsset.dataset.assetGeojsonUrl) {
                setAreasOpacity();
            } else if (currentRasterLayer) {
                // One still loading reads the slider itself.
                rasterProps.opacity = sliderOpacity();
                drawRaster();
            }
        });

        document.getElementById('layerInfoClose').addEventListener('click', () => {
            document.getElementById('layerInfo').classList.remove('visible');
        });
    }

    // Expose to your "View" buttons
    window.viewAsset = function (assetElement) {
        if (!assetElement || assetElement.dataset.visualizable !== 'true') return;

        document.querySelectorAll('.geo-asset-card').forEach(c => c.classList.remove('active'));
        assetElement.classList.add('active');
        assetElement.scrollIntoView({block: 'nearest'});

        currentAsset = assetElement;

        if (assetElement.dataset.assetGeojsonUrl) {
            addAreasLayer(assetElement);
        } else {
            addWeatherRasterLayer(assetElement);
        }

        const b = parseBounds(assetElement.dataset.assetBounds);
        map.fitBounds([[b[0], b[1]], [b[2], b[3]]], {padding: 40, duration: 500});
    };

    // -----------------------------
    // WeatherLayers RasterLayer
    // -----------------------------
    async function addWeatherRasterLayer(assetElement) {
        if (!deckOverlay) return;
        const request = ++layerRequest;

        // Titiler's on-demand encoded texture (ADR 0021) — computed
        // server-side from the item + variable, never a stored object.
        const textureUrl = assetElement.dataset.assetTextureUrl;
        const bounds = parseBounds(assetElement.dataset.assetBounds); // [w,s,e,n]

        // The texture's encoding range, from the server's render contract:
        // what a code decodes back into a value over, for the hover readout.
        const imageUnscale = JSON.parse(assetElement.dataset.assetImageUnscale || 'null');
        // The curve a code decodes through (#787).
        const encoding = JSON.parse(assetElement.dataset.assetEncoding || 'null');
        // The map is coloured code by code from the style's colour table,
        // the one Titiler colours tiles with (#785).
        const colourTable = JSON.parse(assetElement.dataset.assetColourTable || 'null');

        if (!textureUrl) {
            clearDeckLayers();
            updateLayerInfo(assetElement);
            return;
        }

        // Show loading
        const loadingEl = document.getElementById('mapLoading');
        loadingEl.hidden = false;

        // Clear previous layers first
        clearDeckLayers();

        try {
            currentImageUnscale = imageUnscale;
            currentEncoding = encoding;
            tooltipControl.setConfig({
                ...tooltipControl.getConfig(),
                unitFormat: {unit: assetElement.dataset.assetUnits || ''},
            });

            // Load as texture data
            const image = await WeatherLayers.loadTextureData(textureUrl);
            if (request !== layerRequest) return;

            rasterProps = {
                id: 'weather-raster',
                // Between the basemap and its labels, so labels stay readable.
                beforeId: GeoRivaBasemap.anchorId,
                image,
                bounds, // [west, south, east, north]
                imageSmoothing: true,
                imageInterpolation: "LINEAR",
                // Codes, not values: identity unscale over the colour table.
                imageUnscale: GeoRivaColourTable.LAYER_UNSCALE,
                palette: GeoRivaColourTable.layerPalette(colourTable),
                opacity: sliderOpacity(),
                visible: true,
                pickable: true
            };
            drawRaster();

        } catch (err) {
            if (request !== layerRequest) return;
            console.error('WeatherLayers RasterLayer failed: ', err);

            currentRasterLayer = null;
            deckOverlay.setProps({layers: []});
        }

        map.once('idle', () => {
            if (request === layerRequest) loadingEl.hidden = true;
        });
        updateLayerInfo(assetElement);
    }

    function sliderOpacity() {
        return parseInt(document.getElementById('opacitySlider').value, 10) / 100;
    }

    // The layer is made again for each change: more reliable than changing it in interleaved mode.
    function drawRaster() {
        currentRasterLayer = new WeatherLayers.RasterLayer(rasterProps);
        deckOverlay.setProps({layers: [currentRasterLayer]});
    }

    function clearDeckLayers() {
        currentRasterLayer = null;
        if (deckOverlay) deckOverlay.setProps({layers: []});

        // Remove fallback if present
        try {
            if (map.getLayer('asset-layer-fallback')) map.removeLayer('asset-layer-fallback');
            if (map.getSource('asset-source')) map.removeSource('asset-source');
        } catch (e) {
        }
        clearAreas();
    }

    // -----------------------------
    // Shapes: a GeoJSON asset, a feature per level, drawn by shapes.js (ADR 0067)
    // -----------------------------
    function clearAreas() {
        GeoRivaShapes.remove(map);
    }

    function setAreasOpacity() {
        GeoRivaShapes.setOpacity(map, sliderOpacity());
    }

    async function addAreasLayer(assetElement) {
        const request = ++layerRequest;
        clearDeckLayers();
        const loadingEl = document.getElementById('mapLoading');
        loadingEl.hidden = false;
        try {
            const data = await GeoRivaShapes.fetch(assetElement.dataset.assetGeojsonUrl);
            if (request !== layerRequest) return;
            GeoRivaShapes.draw(map, data, {beforeId: GeoRivaBasemap.anchorId});
            setAreasOpacity();
            document.getElementById('layerTitle').textContent = assetElement.dataset.assetName || 'Areas';
            // Each level says its unit (or none, for an index): none is printed again beneath.
            document.getElementById('layerUnits').textContent = '';
            GeoRivaShapes.renderLegend(document.getElementById('legendScale'), data.features);
            document.getElementById('layerInfo').classList.add('visible');
        } catch (err) {
            console.error('Areas could not be drawn: ', err);
        } finally {
            if (request === layerRequest) loadingEl.hidden = true;
        }
    }


    // -----------------------------
    // Helpers
    // -----------------------------
    function parseBounds(boundsStr) {
        return (boundsStr || '').split(',').map(Number);
    }

    function safeParseFloat(v) {
        const n = parseFloat(v);
        return Number.isFinite(n) ? n : NaN;
    }

    /**
     * Update the legend panel with layer info. The legend is laid out
     * on the server, like the map (#790), and drawn as it comes.
     */
    function updateLayerInfo(assetElement) {
        const name = assetElement.dataset.assetName || 'Layer';
        const units = assetElement.dataset.assetUnits;

        document.getElementById('layerTitle').textContent = name;
        document.getElementById('layerUnits').textContent = units || '';
        GeoRivaLegend.render(
            document.getElementById('legendScale'),
            JSON.parse(assetElement.dataset.assetLegend || 'null')
        );

        document.getElementById('layerInfo').classList.add('visible');
    }

})();
