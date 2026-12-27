// The collection page's date picker and filter form (#1084). Run with `just admin-js-test`.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import vm from "node:vm";

import { Element } from "../../../core/tests/js/tree_dom.mjs";

const SCRIPT = readFileSync(new URL("../../datasets/static/js/collection-detail.js", import.meta.url), "utf8");

/** A `<select>` whose first option is its placeholder. */
class Select extends Element {
  constructor(id) {
    super("select");
    Object.assign(this, { id, disabled: true });
    this.appendChild(new Option());
  }

  get options() {
    return this.children;
  }

  set innerHTML(_) {
    this.replaceChildren();
  }

  get value() {
    return (this.children.findLast((option) => option.selected) ?? this.children[0])?.value ?? "";
  }

  set value(value) {
    this.children?.forEach((option) => (option.selected = option.value === String(value)));
  }

  set selectedIndex(index) {
    this.children.forEach((option, at) => (option.selected = at === index));
  }

  /** The values offered, without the placeholder's. */
  get offered() {
    return this.children.slice(1).map((option) => Number(option.value));
  }
}

class Option extends Element {
  #value = "";

  constructor() {
    super("option");
    Object.defineProperty(this, "value", {
      get: () => this.#value,
      set: (value) => (this.#value = String(value)),
    });
  }

  cloneNode() {
    return new Option();
  }
}

/** The page after its script has run, and what a visitor and a slow server do to it. */
function openPage({ date = "", narrow = false } = {}) {
  const body = new Element("body");
  const form = body.appendChild(new Element("form"));
  form.id = "grItemsFilterForm";
  const submitted = [];
  form.submit = () =>
    submitted.push(form.querySelectorAll("input").some((input) => input.name === "date" && !input.disabled));

  if (date) form.appendChild(Object.assign(new Element("input"), { id: "grDateCarried", name: "date", value: date }));
  const variable = form.appendChild(Object.assign(new Element("input"), { name: "variable" }));
  const run = form.appendChild(Object.assign(new Element("input"), { name: "run" }));

  const picker = form.appendChild(new Element("div"));
  picker.id = "grDatePicker";
  Object.assign(picker.dataset, { endpoint: "/dates/", pickerType: "date", variable: "t2m", current: date });
  Object.assign(picker.dataset, { defaultYear: "", defaultMonth: "", defaultDay: "" });
  const [year, month, day, hour] = ["Year", "Month", "Day", "Hour"].map((part) =>
    picker.appendChild(new Select(`grPicker${part}`)),
  );
  picker.appendChild(Object.assign(new Element("button"), { id: "grPickerApply", disabled: true }));

  const metadata = body.appendChild(Object.assign(new Element("details"), { open: true }));
  metadata.className = "gr-collection-metadata-details";

  const asked = [];
  const page = {
    URL,
    URLSearchParams,
    document: {
      getElementById: (id) => body.querySelector(`#${id}`),
      querySelector: (selector) => body.querySelector(selector),
      querySelectorAll: (selector) => body.querySelectorAll(selector),
      createElement: () => new Option(),
    },
    matchMedia: () => ({ matches: narrow }),
    fetch: (url) =>
      new Promise((resolve) => {
        asked.push({ query: new URL(url, "http://portal.test").search, resolve });
      }),
  };
  page.window = page;
  vm.runInNewContext(SCRIPT, page, { filename: "collection-detail.js" });

  return {
    ...{ variable, run, year, month, day, hour, submitted, metadata },
    /** Answers the oldest unanswered request whose query holds `part`. */
    async answer(part, values) {
      const at = asked.findIndex(({ query }) => query.includes(part));
      assert.notEqual(at, -1, `nothing asked for ${part}`);
      asked.splice(at, 1)[0].resolve({ json: async () => ({ values }) });
      await new Promise(setImmediate);
    },
    pick(select, value) {
      select.value = value;
      select.dispatch("change");
    },
  };
}

test("an earlier year's months arriving last are ignored", async () => {
  const page = openPage();
  await page.answer("level=years", [2024, 2025]);
  page.pick(page.year, 2024);
  page.pick(page.year, 2025);

  await page.answer("year=2025", [1, 2]);
  await page.answer("year=2024", [11, 12]);

  assert.deepEqual(page.month.offered, [1, 2]);
});

test("an earlier month's days, and an earlier day's hours, are ignored too", async () => {
  const page = openPage();
  await page.answer("level=years", [2025]);
  page.pick(page.year, 2025);
  await page.answer("level=months", [1, 2]);

  page.pick(page.month, 1);
  page.pick(page.month, 2);
  await page.answer("month=2", [27, 28]);
  await page.answer("month=1", [30, 31]);
  assert.deepEqual(page.day.offered, [27, 28]);

  page.pick(page.day, 27);
  page.pick(page.day, 28);
  await page.answer("day=28", [0, 6]);
  await page.answer("day=27", [12, 18]);
  assert.deepEqual(page.hour.offered, [0, 6]);
});

test("a year taken back leaves no months behind", async () => {
  const page = openPage();
  await page.answer("level=years", [2025]);
  page.pick(page.year, 2025);
  page.pick(page.year, "");
  await page.answer("year=2025", [1, 2]);

  assert.equal(page.month.disabled, true);
});

test("the filtered date is opened with, level by level", async () => {
  const page = openPage({ date: "2025-03-15" });
  await page.answer("level=years", [2024, 2025]);
  await page.answer("level=months", [2, 3]);
  await page.answer("level=days", [14, 15]);
  await page.answer("level=hours", [0, 6]);

  assert.deepEqual([page.year.value, page.month.value, page.day.value], ["2025", "3", "15"]);
  assert.deepEqual(page.hour.offered, [0, 6]);
});

test("another variable keeps the date filter, another run clears it", () => {
  const page = openPage({ date: "2025-03" });
  page.run.dispatch("change");
  assert.deepEqual(page.submitted, [false]);

  // Back to this page as it was left, as a browser may restore it.
  page.variable.dispatch("change");
  assert.deepEqual(page.submitted, [false, true]);
});

test("the metadata starts folded on a narrow page only", () => {
  assert.equal(openPage({ narrow: true }).metadata.open, false);
  assert.equal(openPage({ narrow: false }).metadata.open, true);
});
