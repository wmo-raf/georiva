// The item page's script for a test, over whatever the test puts in its window (#1084). The script starts the page
// as it loads, which needs a real map; here it is loaded without that, so a test can call one method on an object
// holding only what that method reads:
//
//   const { ItemDetailMap } = loadItemPage({ document: ... });
//   const page = Object.assign(Object.create(ItemDetailMap.prototype), { map: ... });
import { readFileSync } from "node:fs";
import vm from "node:vm";

const SCRIPT = new URL("../../datasets/static/js/item-detail.js", import.meta.url);
const BOOT = "\nnew ItemDetailMap(";

/** The page's window after its script has loaded into one holding `globals`, with the class it defines. */
export function loadItemPage(globals = {}) {
  const source = readFileSync(SCRIPT, "utf8");
  const boot = source.lastIndexOf(BOOT);
  if (boot === -1) throw new Error("item-detail.js no longer starts the page as this loader expects");
  const page = { console, URL, URLSearchParams, ...globals };
  page.window = page;
  vm.createContext(page);
  page.ItemDetailMap = vm.runInContext(`${source.slice(0, boot)}\nItemDetailMap;`, page, {
    filename: "item-detail.js",
  });
  return page;
}
