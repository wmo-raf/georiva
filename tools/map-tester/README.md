# Map tester

A developer tool for checking that the URLs a collection page's **Connect** panel gives out work in Leaflet,
MapLibre GL and OpenLayers. It draws one layer in all three side by side. Keep it working when the Connect URLs, the
how-to snippets, the WMTS shim or the tile gate change.

```bash
python3 -m http.server 8765 -d tools/map-tester
# open http://localhost:8765/
```

It is served on purpose from an origin other than GeoRiva's, the way an outside web map would use the URLs, so CORS
problems show up. It needs the dev stack behind the proxy (`http://<host>/titiler/…`, port 80). Port 8000 has no tile
routes. Libraries come from jsDelivr; there is no build.

## Using it

1. Paste the **XYZ tiles** URL from the Connect panel. The WMTS service and Capabilities URLs are filled in from it
   when left empty.
2. For a private collection, put a `grv_…` key in **API key**. It replaces `YOUR_KEY` everywhere.
3. Press **Load**. Times come from the collection's EDR document, paired with their runs the way the XYZ how-to does
   it. The picker starts at the layer's `Default` from the Capabilities document.
4. Switch **Protocol**:
   - **XYZ**: all three panes draw the XYZ template.
   - **WMTS**: Leaflet and MapLibre send KVP `GetTile` to the service URL. Neither library reads capabilities, so
     the page reads them for the GetTile address. OpenLayers builds its own source with `optionsFromCapabilities`,
     reading the service URL's `GetCapabilities` or the Capabilities document, and asks for tiles by KVP or REST.
     Leaflet and MapLibre don't test REST: in WebMercatorQuad the REST template is the XYZ URL with its placeholders
     renamed.

In XYZ mode the Leaflet and MapLibre panes follow `pages/datasets/templates/datasets/includes/connect_howto_xyz.html`,
so a broken snippet shows up here too.

Each pane counts tiles requested, loaded and failed. When a tile fails, the page fetches it again to read the
status and body. **Blocked by CORS** means the browser hid the response: the tile gate's 401 and 404 answers carry
no `Access-Control-Allow-Origin` (#954).

A setup can be shared as a link:
`?xyz=…&kvp=…&caps=…&proto=wmts&encoding=REST&olCapsFrom=doc`. A key put in the link lands in browser history, so
type it into the field instead.

## Known behaviour it shows

- EDR lists the collection's times, not the variable's. An accumulation has no step 0, so some times return 404 for
  some variables. That is expected (#896).
- A global layer whose WGS84BoundingBox stops at its last cell centre (e.g. 179.75) keeps OpenLayers from wrapping
  the dateline, so it asks for negative TileCols, which are refused with 400. The page sets `wrapX: true`, as a client
  would have to.
