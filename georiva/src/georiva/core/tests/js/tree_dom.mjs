// The little of the DOM the tree's scripts touch: elements, listeners that bubble, and selectors made of a tag,
// classes, an id, attributes and `:scope >`. No package to install, as `just admin-js-test` needs none.

const TOKEN = /^(?:([a-z]+)|\.([\w-]+)|#([\w-]+)|\[([\w-]+)(?:="([^"]*)")?\])/;

function matches(element, selector) {
  let rest = selector.trim();
  while (rest) {
    const found = TOKEN.exec(rest);
    if (!found) throw new Error(`tree_dom.mjs cannot read the selector ${selector}`);
    const [text, tag, className, id, attribute, value] = found;
    if (tag && element.tagName !== tag) return false;
    if (className && !element.classList.contains(className)) return false;
    if (id && element.id !== id) return false;
    if (attribute) {
      const held = element.getAttribute(attribute);
      if (held === null || (value !== undefined && held !== value)) return false;
    }
    rest = rest.slice(text.length);
  }
  return true;
}

const matchesAny = (element, selectors) => selectors.split(",").some((selector) => matches(element, selector));

export class Element {
  constructor(tagName) {
    Object.assign(this, { tagName, children: [], parentElement: null, attributes: {}, listeners: {}, text: "" });
    Object.assign(this, { value: "", checked: false, hidden: false, className: "", id: "" });
    const attributes = this.attributes;
    const nameOf = (key) => "data-" + String(key).replace(/[A-Z]/g, (letter) => "-" + letter.toLowerCase());
    this.dataset = new Proxy(
      {},
      {
        get: (_, key) => attributes[nameOf(key)],
        set: (_, key, value) => ((attributes[nameOf(key)] = String(value)), true),
      },
    );
    const classes = () => this.className.split(" ").filter(Boolean);
    this.classList = {
      contains: (name) => classes().includes(name),
      add: (name) => this.classList.toggle(name, true),
      remove: (name) => this.classList.toggle(name, false),
      toggle: (name, on = !classes().includes(name)) => {
        this.className = [...classes().filter((held) => held !== name), ...(on ? [name] : [])].join(" ");
      },
    };
  }

  get textContent() {
    return this.text + this.children.map((child) => child.textContent).join("");
  }

  set textContent(text) {
    this.replaceChildren();
    this.text = text;
  }

  setAttribute(name, value) {
    this.attributes[name] = String(value);
  }

  removeAttribute(name) {
    delete this.attributes[name];
  }

  getAttribute(name) {
    return name === "hidden" ? (this.hidden ? "" : null) : (this.attributes[name] ?? null);
  }

  hasAttribute(name) {
    return this.getAttribute(name) !== null;
  }

  appendChild(child) {
    child.parentElement = this;
    this.children.push(child);
    return child;
  }

  replaceChildren() {
    this.children.forEach((child) => (child.parentElement = null));
    this.children = [];
  }

  contains(other) {
    return other === this || this.children.some((child) => child.contains(other));
  }

  closest(selectors) {
    return matchesAny(this, selectors) ? this : (this.parentElement?.closest(selectors) ?? null);
  }

  querySelectorAll(selector) {
    if (selector.startsWith(":scope > ")) {
      return this.children.filter((child) => matchesAny(child, selector.slice(":scope > ".length)));
    }
    return this.children.flatMap((child) => [
      ...(matchesAny(child, selector) ? [child] : []),
      ...child.querySelectorAll(selector),
    ]);
  }

  querySelector(selector) {
    return this.querySelectorAll(selector)[0] ?? null;
  }

  addEventListener(type, listener) {
    (this.listeners[type] ??= []).push(listener);
  }

  dispatch(type, detail = {}) {
    const event = { type, target: this, preventDefault() {}, ...detail };
    for (let at = this; at; at = at.parentElement) {
      (at.listeners[type] ?? []).forEach((listener) => listener(event));
    }
  }

  focus() {}

  scrollIntoView() {}
}

/** An icon's `<template>`, or a piece of text. */
export class Leaf extends Element {
  constructor(text = "") {
    super("#text");
    this.text = text;
    this.content = { cloneNode: () => new Leaf() };
  }
}
