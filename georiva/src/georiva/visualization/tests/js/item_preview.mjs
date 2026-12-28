// The admin item preview, open in a test (#1084): its own script, with a map, a deck and a WeatherLayers that keep
// what they are given, and textures and documents that arrive when the test says so.
//
//   const page = await openItemPreview([{ name: "Rain", unit: "mm" }, { name: "Wind", unit: "m/s" }]);
//   await page.arrives("Rain");           // the first card is viewed as the page opens
//   page.view("Wind"); page.hover(0);
import { readFileSync } from "node:fs";
import { setImmediate } from "node:timers/promises";
import vm from "node:vm";

import { Element } from "../../../core/tests/js/tree_dom.mjs";

const SCRIPTS = ["colour_table.js", "shapes.js", "item_preview.js"];
const IDS = [
  ...["map", "basemapBtn", "basemapLabel", "basemapMenu", "layerInfo", "layerTitle", "layerInfoClose"],
  ...["legendScale", "layerUnits", "opacityValue", "opacitySlider", "mapLoading"],
];

/** A map holding the layers and sources drawn on it. */
class FakeMap {
  layers = new Map();
  sources = new Map();
  waiting = [];

  on(type, listener) {
    if (type === "load") this.loaded = listener;
  }
  once(_type, listener) {
    this.waiting.push(listener);
  }
  idle() {
    this.waiting.splice(0).forEach((listener) => listener());
  }
  addControl() {}
  fitBounds() {}
  getLayer(id) {
    return this.layers.get(id);
  }
  addLayer(layer) {
    this.layers.set(layer.id, layer);
  }
  removeLayer(id) {
    this.layers.delete(id);
  }
  getSource(id) {
    return this.sources.get(id);
  }
  addSource(id, source) {
    this.sources.set(id, source);
  }
  removeSource(id) {
    this.sources.delete(id);
  }
  setFilter(id, filter) {
    this.layers.get(id).filter = filter;
  }
  setPaintProperty(id, name, value) {
    this.layers.get(id).paint[name] = value;
  }
}

/** One card a `{ name, unit, range, areas }`, `areas` for an asset of Shapes. */
export async function openItemPreview(assets) {
  const body = new Element("body");
  const byId = Object.fromEntries(IDS.map((id) => [id, Object.assign(new Element("div"), { id })]));
  Object.values(byId).forEach((element) => body.appendChild(element));
  Object.assign(byId.map.dataset, { basemapStyle: "/style.json", bounds: "[20, -10, 50, 10]" });
  byId.opacitySlider.value = "100";
  for (const { name, unit = "", range = [0, 255], areas = false } of assets) {
    const card = body.appendChild(Object.assign(new Element("div"), { className: "geo-asset-card" }));
    Object.assign(card.dataset, {
      visualizable: true,
      assetName: name,
      assetUnits: unit,
      assetBounds: "20,-10,50,10",
      assetImageUnscale: JSON.stringify(range),
      assetTextureUrl: areas ? "" : name,
      assetGeojsonUrl: areas ? name : "",
    });
  }

  // What is on its way, by the asset's name, which is its address here.
  const asked = [];
  const ask = (name) => new Promise((resolve, reject) => asked.push({ name, resolve, reject }));
  const settle = async (name, how, value) => {
    const at = asked.findIndex((request) => request.name === name);
    asked.splice(at, 1)[0][how](value);
    await setImmediate();
  };

  const map = new FakeMap();
  let overlay, readout;
  const deckgl = {
    props: {},
    getCanvas: () => ({ parentElement: body }),
    setProps(props) {
      Object.assign(this.props, props);
    },
  };
  const documentListeners = {};
  const page = {
    console: { ...console, error() {} },
    setTimeout,
    document: {
      getElementById: (id) => byId[id],
      querySelector: (selector) => body.querySelector(selector),
      querySelectorAll: (selector) => body.querySelectorAll(selector),
      addEventListener: (type, listener) => (documentListeners[type] = listener),
    },
    fetch: (url) => ask(url),
    maplibregl: {
      Map: function () {
        return map;
      },
      NavigationControl: class {},
    },
    deck: {
      MapboxOverlay: class {
        layers = [];
        _deck = deckgl;
        constructor() {
          overlay = this;
        }
        setProps({ layers }) {
          this.layers = layers;
        }
      },
    },
    WeatherLayers: {
      loadTextureData: ask,
      RasterLayer: class {
        constructor(props) {
          this.props = props;
        }
      },
      // As the real one: a config is taken whole, and only once it is on the page.
      TooltipControl: class {
        constructor(config) {
          this.config = config;
        }
        addTo() {
          this.added = true;
        }
        getConfig() {
          return { ...this.config };
        }
        setConfig(config) {
          if (this.added) this.config = config;
        }
        updatePickingInfo(info) {
          readout = `${info.raster.value} ${this.config.unitFormat.unit}`.trim();
        }
      },
    },
    GeoRivaBasemap: { anchorId: "labels", load: async () => ({}), apply() {} },
    GeoRivaLegend: { render() {} },
  };
  page.window = page;
  vm.createContext(page);
  for (const name of SCRIPTS) {
    const url = new URL(`../../static/js/${name}`, import.meta.url);
    vm.runInContext(readFileSync(url, "utf8"), page, { filename: name });
  }
  page.GeoRivaShapes.renderLegend = () => {};

  documentListeners.DOMContentLoaded();
  await setImmediate();
  map.loaded();
  await setImmediate();

  return {
    view(name) {
      const card = body.querySelector(`.geo-asset-card[data-asset-name="${name}"]`);
      card.listeners.click.forEach((listener) => listener.call(card));
    },
    arrives: (name) => settle(name, "resolve", name),
    areasArrive: (name) => settle(name, "resolve", { ok: true, json: async () => ({ features: [] }) }),
    fails: (name) => settle(name, "reject", new Error("no answer")),
    idle: () => map.idle(),
    asked: () => asked.map((request) => request.name),
    slideOpacity(percent) {
      byId.opacitySlider.value = String(percent);
      byId.opacitySlider.dispatch("input");
    },
    /** What the readout says over a cell holding `code`. */
    hover(code) {
      deckgl.props.onHover({ raster: { value: code } });
      return readout;
    },
    /** The rasters drawn, by name, and whether areas are. */
    drawn: () => ({
      rasters: Array.from(overlay.layers, (layer) => layer.props.image),
      areas: map.layers.has("gr-shapes-fill"),
    }),
    rasterOpacity: () => overlay.layers[0]?.props.opacity,
    title: () => byId.layerTitle.textContent,
    loading: () => !byId.mapLoading.hidden,
  };
}
