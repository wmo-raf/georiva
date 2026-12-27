// The public pages' filter cards, which a narrow page folds until asked for (#1110). Run with `just admin-js-test`.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import vm from "node:vm";

import { Element } from "../../../core/tests/js/tree_dom.mjs";

const SCRIPT = readFileSync(new URL("../../../config/static/js/georiva.js", import.meta.url), "utf8");

/** A page holding one filter card, as served, on a page of one column or of two. */
function openPage({ narrow, state = "closed" }) {
  const body = new Element("body");
  const card = body.appendChild(new Element("div"));
  card.id = "filter";
  card.className = "gr-sidebar-filter is-open";
  if (state) card.setAttribute("data-narrow", state);
  const header = card.appendChild(new Element("div"));
  header.setAttribute("data-filter-toggle", "filter");
  const changed = [];
  const page = {
    MutationObserver: class {
      constructor(callback) {
        changed.push(callback);
      }
      observe() {}
    },
    document: {
      getElementById: (id) => body.querySelector(`#${id}`),
      querySelectorAll: (selector) => body.querySelectorAll(selector),
      addEventListener() {},
    },
    matchMedia: () => ({ matches: narrow, addEventListener() {} }),
  };
  page.window = page;
  vm.runInNewContext(SCRIPT, page, { filename: "georiva.js" });
  /** As the browser does once the card's attributes have changed. */
  const settle = () => changed.forEach((callback) => callback());
  return { card, header, settle };
}

test("on a narrow page a card unfolds and folds on its header", () => {
  const { card, header } = openPage({ narrow: true });

  header.dispatch("click");
  assert.equal(card.dataset.narrow, "open");
  header.dispatch("click");
  assert.equal(card.dataset.narrow, "closed");
});

test("beside the page a card folds on its header, and stays folded where the page is narrow", () => {
  const { card, header } = openPage({ narrow: false });

  header.dispatch("click");

  assert.ok(!card.classList.contains("is-open"));
  assert.equal(card.dataset.narrow, "closed");
});

test("a group inside a card has one state for both", () => {
  const { card, header } = openPage({ narrow: true, state: null });

  header.dispatch("click");

  assert.ok(!card.classList.contains("is-open"));
});

test("a header is a button for the keyboard and a screen reader, and says whether its card is open", () => {
  const { card, header, settle } = openPage({ narrow: true });
  assert.equal(header.getAttribute("role"), "button");
  assert.equal(header.getAttribute("tabindex"), "0");
  assert.equal(header.getAttribute("aria-expanded"), "false");

  let scrolled = true;
  header.dispatch("keydown", { key: " ", preventDefault: () => (scrolled = false) });
  settle();
  assert.equal(card.dataset.narrow, "open");
  assert.equal(header.getAttribute("aria-expanded"), "true");
  assert.equal(scrolled, false);

  // The item page folds its picker itself once a variable is chosen.
  card.dataset.narrow = "closed";
  settle();
  assert.equal(header.getAttribute("aria-expanded"), "false");
});

test("beside the page a card says it is open, whatever it is where the page is narrow", () => {
  assert.equal(openPage({ narrow: false }).header.getAttribute("aria-expanded"), "true");
});
