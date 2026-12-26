// The admin item preview draws and describes the asset last chosen (#1084). Run with `just admin-js-test`.
import assert from "node:assert/strict";
import { test } from "node:test";

import { openItemPreview } from "./item_preview.mjs";

test("the hover readout is in the unit of the asset viewed", async () => {
  const page = await openItemPreview([
    { name: "Temperature", unit: "°C" },
    { name: "Rain", unit: "mm" },
    { name: "SPI", unit: "" },
  ]);
  await page.arrives("Temperature");
  assert.equal(page.hover(25), "25 °C");

  page.view("Rain");
  await page.arrives("Rain");
  assert.equal(page.hover(25), "25 mm");

  page.view("SPI");
  await page.arrives("SPI");
  assert.equal(page.hover(25), "25");
});

test("a texture that arrives after another asset was chosen is not drawn", async () => {
  const page = await openItemPreview([
    { name: "Slow", unit: "mm", range: [0, 255] },
    { name: "Quick", unit: "m/s", range: [0, 510] },
  ]);
  page.view("Quick");
  await page.arrives("Quick");
  await page.arrives("Slow");

  assert.deepEqual(page.drawn(), { rasters: ["Quick"], areas: false });
  assert.equal(page.title(), "Quick");
  assert.equal(page.hover(10), "20 m/s");
});

test("a texture that fails after another asset was chosen takes nothing off the map", async () => {
  const page = await openItemPreview([{ name: "Slow" }, { name: "Quick" }]);
  page.view("Quick");
  await page.arrives("Quick");
  await page.fails("Slow");

  assert.deepEqual(page.drawn(), { rasters: ["Quick"], areas: false });
  assert.equal(page.title(), "Quick");
});

test("the map is still loading while the asset last chosen is", async () => {
  const page = await openItemPreview([{ name: "First" }, { name: "Last" }]);
  page.view("Last");
  await page.arrives("First");
  page.idle();
  assert.equal(page.loading(), true);

  await page.arrives("Last");
  page.idle();
  assert.equal(page.loading(), false);
});

test("an asset drawn and left before the map settled does not end the next one's loading", async () => {
  const page = await openItemPreview([{ name: "First" }, { name: "Last" }]);
  await page.arrives("First");
  page.view("Last");
  page.idle();
  assert.equal(page.loading(), true);
});

test("a raster and areas are never drawn together, whichever arrives last", async () => {
  const page = await openItemPreview([{ name: "Rain" }, { name: "Alerts", areas: true }]);
  page.view("Alerts");
  await page.areasArrive("Alerts");
  await page.arrives("Rain");
  assert.deepEqual(page.drawn(), { rasters: [], areas: true });
  assert.equal(page.title(), "Alerts");

  page.view("Rain");
  page.view("Alerts");
  page.view("Rain");
  await page.arrives("Rain");
  await page.arrives("Rain");
  await page.areasArrive("Alerts");
  assert.deepEqual(page.drawn(), { rasters: ["Rain"], areas: false });
  assert.equal(page.title(), "Rain");
});

test("the opacity slider draws the same texture again, without asking for it", async () => {
  const page = await openItemPreview([{ name: "Rain" }]);
  page.slideOpacity(60);
  await page.arrives("Rain");
  assert.equal(page.rasterOpacity(), 0.6);

  page.slideOpacity(30);
  assert.deepEqual(page.asked(), []);
  assert.deepEqual(page.drawn().rasters, ["Rain"]);
  assert.equal(page.rasterOpacity(), 0.3);
});
