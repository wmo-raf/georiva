# Opening a restricted file in QGIS: the check a person does

Automated tests cover the API key header on the API, the Download gate, the tile routes and both nginx caches
([#1005](https://github.com/wmo-raf/georiva/issues/1005)). They cannot run QGIS. Do this once, in real QGIS,
against a real instance, and record the result on the issue.

## Before you start

- QGIS 4.2 or later. In **Help ▸ About**, check that GDAL is 3.11 or later. Note both versions.
- A dataset whose Download access is **Restricted**, with at least one file, and an account that may download it.
- Two API keys from your account page, one for each method, so you can revoke them separately.
- `nginx.conf` reloaded on the instance: `docker compose restart georiva-web-proxy`.

Below, `HOST` is the instance's address, such as `https://kenya.example.org`.

## 1. With the `X-API-Key` header

1. **Layer ▸ Add Layer ▸ Add Layer from STAC Catalog…**, then **New**.
2. Name it, and set the URL to `HOST/api/stac/`.
3. Under **Authentication ▸ Configurations**, add a configuration of type **API Header**. Header key: `X-API-Key`.
   Header value: the first key. Save.
4. Choose **Connect**, find an item of the restricted dataset, and add its GeoTIFF asset as a layer.

- [ ] The layer draws.
- [ ] **Identify** on a pixel gives a value.
- [ ] The organisation's download log shows your account and the first key. Several rows for one file are expected.

Then change the header key to `Authorization` and its value to `Bearer ` followed by the key, and add the layer again.

- [ ] It fails. This is the fault the new header avoids; if it opens, note the versions on the issue.

## 2. With the key in the address

1. On the dataset page, open the item and copy the file's address (`HOST/api/downloads/…/`).
2. **Layer ▸ Add Layer ▸ Add Raster Layer…**. Source type: **Protocol: HTTP(S), cloud, etc.**, then
   **HTTP/HTTPS/FTP**.
3. As the URI, paste the address followed by `?api_key=` and the second key. Choose **Add**.

- [ ] The layer draws, and **Identify** gives the same value as in part 1 at the same place.
- [ ] If you have QGIS 3.44 or another version before 4.2, this method works there too.

## 3. Revoking

1. Revoke both keys on your account page.
2. Start QGIS again and repeat one of the two methods.

- [ ] The file no longer opens.
