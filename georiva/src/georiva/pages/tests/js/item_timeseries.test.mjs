// The item page's timeseries panel: what it asks the point API for, and what it shows of the answer (#1084).
// The chart is the page's own ECharts, drawn to SVG. Run with `just admin-js-test`.
import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { after, test } from "node:test";

import { loadItemPage } from "./item_page.mjs";

// A visitor east of UTC, whose midnights are the evening before in UTC.
process.env.TZ = "Africa/Nairobi";

const echarts = createRequire(import.meta.url)("../../../visualization/static/js/vendor/echarts.min.js");

const ITEM_TIME = "2026-12-23T06:00:00Z";
const HOUR = 3600 * 1000;

const pause = () => new Promise((resolve) => setTimeout(resolve, 0));

// A chart left open keeps its animation loop, and so this process, running.
const charts = [];
after(() => charts.forEach((chart) => chart.dispose()));
function openChart() {
  charts.push(echarts.init(null, null, { renderer: "svg", ssr: true, width: 900, height: 300 }));
  return charts.at(-1);
}

/** An item page whose API answers `answer`, with what it asked for, its elements by id, and its map's handlers. */
function openPage(answer = {}, { shapesUrls = {}, variables = [] } = {}) {
  const elements = new Map();
  const element = (extra = {}) => ({ style: {}, dataset: {}, hidden: false, textContent: "", handlers: {}, ...extra });
  const el = (id) => {
    if (!elements.has(id)) {
      elements.set(id, {
        ...element(),
        scrollIntoView() {},
        addEventListener(name, handler) { this.handlers[name] = handler; },
      });
    }
    return elements.get(id);
  };
  const buttons = variables.map((slug) => ({
    dataset: { variableSlug: slug },
    classList: { add() {}, remove() {} },
    addEventListener(name, handler) { this[name] = handler; },
  }));
  const asked = [];
  const placed = [];
  const popups = [];
  class Placed {
    setLngLat(at) { placed.push(at); return this; }
    setHTML(html) { popups.push(html); return this; }
    addTo() { return this; }
    remove() {}
  }
  const loaded = loadItemPage({
    document: {
      getElementById: el,
      documentElement: {},
      querySelectorAll: (selector) => (selector === ".gr-map-var-btn" ? buttons : []),
      dispatchEvent() {},
    },
    CustomEvent: class {},
    history: { replaceState() {} },
    location: { origin: "https://kmd.example", href: "https://kmd.example/item/" },
    matchMedia: () => ({ addEventListener() {} }),
    getComputedStyle: () => ({ getPropertyValue: () => "#333" }),
    setTimeout,
    maplibregl: { Popup: Placed, Marker: Placed },
    GeoRivaColourTable: { decodePick: () => null },
    echarts: { init: openChart },
    fetch: async (url) => {
      asked.push(new URL(url).searchParams);
      return { ok: true, json: async () => ({ units: "mm", reference_time: null, narrowed_to: null, ...answer }) };
    },
  });
  const map = { handlers: {}, on(name, handler) { this.handlers[name] = handler; } };
  const page = Object.assign(Object.create(loaded.ItemDetailMap.prototype), {
    config: { catalogSlug: "c", collectionSlug: "k", itemTime: ITEM_TIME, shapesUrls },
    parameterNames: {}, currentVarSlug: "rain", layerMode: "raster", tsRun: "", tsRunToggle: null, tsRequest: 0,
    tsChart: null, tsPoint: null, tsMarker: null, currentPopup: null, shapes: null, lastPickInfo: null,
    deckgl: { pickObject: () => null }, map,
    _syncBoundaryControls() {},
    async _applyLayerMode() {},
  });
  return { page, el, asked, placed, popups, map, buttons };
}

/** `count` values from `start`, `step` hours apart, as the point API answers them. */
function series(start, step, count) {
  return Array.from({ length: count }, (_, i) => ({
    time: new Date(Date.parse(start) + i * step * HOUR).toISOString().replace(".000", ""),
    value: i,
  }));
}

/** The labels under the chart's time axis, in order. */
function axisLabels(page) {
  const texts = [...page.tsChart.renderToSVGString().matchAll(/<text[^>]*>([^<]+)<\/text>/g)].map((m) => m[1]);
  return texts.filter((text) => /[A-Z][a-z]{2}|:/.test(text) && text !== "Selected");
}

/** What the tooltip says of the value at `time`. */
function tooltip(page, time) {
  return page.tsChart.getOption().tooltip[0].formatter([{ axisValue: Date.parse(time), value: [time, 3] }]);
}

test("a monthly series is labelled with its own months, each once, for a visitor east of UTC", async () => {
  const months = Array.from({ length: 5 }, (_, i) => ({ time: `2025-0${i + 1}-01T00:00:00Z`, value: i }));
  const { page } = openPage({ data: months });

  await page._fetchAndRenderTimeseries(0, 36);

  // The chart leaves out the label of a tick at its very end.
  assert.deepEqual(axisLabels(page), ["Jan 2025", "Feb 2025", "Mar 2025", "Apr 2025"]);
});

test("a 6-hourly series of days names each day on its axis", async () => {
  const { page } = openPage({ data: series("2026-12-22T12:00:00Z", 6, 21) });

  await page._fetchAndRenderTimeseries(0, 36);

  const labels = axisLabels(page);
  assert.ok(labels.includes("24 Dec"), String(labels));
  assert.equal(new Set(labels).size, labels.length, String(labels));
});

test("a series of hours names the hour on its axis", async () => {
  const { page } = openPage({ data: series("2026-12-22T12:00:00Z", 1, 19) });

  await page._fetchAndRenderTimeseries(0, 36);

  const labels = axisLabels(page);
  assert.ok(labels.includes("22 Dec 18:00"), String(labels));
  assert.equal(new Set(labels).size, labels.length, String(labels));
});

test("the tooltip of a sub-daily series says the hour, in UTC; a daily one says the day", async () => {
  const hourly = openPage({ data: series("2026-12-22T12:00:00Z", 6, 8) }).page;
  await hourly._fetchAndRenderTimeseries(0, 36);
  assert.match(tooltip(hourly, "2026-12-22T18:00:00Z"), /^22 Dec 2026 18:00 UTC<br/);

  const daily = openPage({ data: series("2026-12-01T00:00:00Z", 24, 8) }).page;
  await daily._fetchAndRenderTimeseries(0, 36);
  assert.match(tooltip(daily, "2026-12-02T00:00:00Z"), /^2 Dec 2026<br/);
});

test("the request stays around the item's time, whichever run it asks for", async () => {
  const { page, asked } = openPage({ data: series("2026-12-22T12:00:00Z", 6, 8) });

  await page._fetchAndRenderTimeseries(0, 36);
  page.tsRun = "latest";
  await page._fetchAndRenderTimeseries(0, 36);

  assert.deepEqual(asked.map((params) => params.get("around")), [ITEM_TIME, ITEM_TIME]);
  assert.deepEqual(asked.map((params) => params.get("reference_time")), [null, "latest"]);
});

test("a narrowed chart says which period it covers; a whole one says nothing", async () => {
  const answer = {
    data: series("2026-12-01T00:00:00Z", 24, 20),
    narrowed_to: { time_start: "2026-12-01T00:00:00Z", time_end: "2026-12-20T00:00:00Z" },
  };
  const { page, el } = openPage(answer);
  await page._fetchAndRenderTimeseries(0, 36);
  assert.equal(el("grTsPeriod").hidden, false);
  assert.equal(el("grTsPeriodDates").textContent, "1 Dec 2026 – 20 Dec 2026");

  answer.narrowed_to = null;
  const whole = openPage(answer);
  await whole.page._fetchAndRenderTimeseries(0, 36);
  assert.equal(whole.el("grTsPeriod").hidden, true);
});

test("a click past the antimeridian asks for the longitude it stands for", async () => {
  const { page, asked, popups, map, el } = openPage({ data: series("2026-12-01T00:00:00Z", 24, 3) });
  page._setupMapClickAnalysis();

  for (const lng of [190, -190, 36.817]) {
    map.handlers.click({ lngLat: { lat: 1, lng }, point: {} });
    await pause();
    el("grTsAnalyzeBtn").handlers.click();
    await pause();
  }

  assert.deepEqual(asked.map((params) => params.get("lon")), ["-170", "170", "36.817"]);
  assert.match(popups[0], /-170\.0000/);
});

test("changing to a variable of Shapes closes the panel and asks for no series", async () => {
  const { page, asked, buttons, el } = openPage(
    { data: series("2026-12-01T00:00:00Z", 24, 3) },
    { shapesUrls: { risk: "/api/display/risk/" }, variables: ["rain", "risk"] },
  );
  page._setupVariableButtons();
  page._runAnalysis(0, 36);
  await pause();
  assert.equal(asked.length, 1);

  await buttons[1].click();

  assert.equal(asked.length, 1);
  assert.equal(el("grTimeseriesPanel").style.display, "none");
  assert.equal(page.tsPoint, null);
});

test("a click while Shapes load opens no popup", () => {
  const { page, popups, map } = openPage({}, { shapesUrls: { rain: "/api/display/rain/" } });
  page._setupMapClickAnalysis();

  map.handlers.click({ lngLat: { lat: 1, lng: 2 }, point: {} });

  assert.deepEqual(popups, []);
});

test("a point with no values says so in place of a chart, and the next point's chart is drawn", async () => {
  const answer = { data: [] };
  const { page, el } = openPage(answer);

  await page._fetchAndRenderTimeseries(0, 36);
  assert.equal(el("grTsEmpty").style.display, "flex");
  assert.equal(el("grTsChart").style.display, "none");
  assert.equal(page.tsChart, null);

  answer.data = series("2026-12-01T00:00:00Z", 24, 3);
  await page._fetchAndRenderTimeseries(0, 37);
  assert.equal(el("grTsEmpty").style.display, "none");
  assert.notEqual(el("grTsChart").style.display, "none");
  assert.ok(page.tsChart);
});

test("a single value is drawn as a point, several as a line", async () => {
  const one = openPage({ data: series("2026-12-23T06:00:00Z", 24, 1) }).page;
  await one._fetchAndRenderTimeseries(0, 36);
  assert.equal(one.tsChart.getOption().series[0].symbol, "circle");
  assert.match(tooltip(one, "2026-12-23T06:00:00Z"), /06:00 UTC/);

  const several = openPage({ data: series("2026-12-23T06:00:00Z", 24, 3) }).page;
  await several._fetchAndRenderTimeseries(0, 36);
  assert.equal(several.tsChart.getOption().series[0].symbol, "none");
});
