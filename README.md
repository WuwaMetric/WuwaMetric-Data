# WuwaMetric Data

Static assets and processed JSON data for **WuwaMetric**.

> **⚠️ Disclaimer**
>
> This is a fan-made, non-commercial project. All game assets, images, text, and data are the intellectual property of **Kuro Games**.
>
> This repository is not affiliated with, endorsed, or sponsored by Kuro Games. If you are the copyright holder and wish for this content to be removed, please contact the repository owner.

### Credits

Data and assets are sourced from [Encore.moe](https://encore.moe/).

### Data layout

The repository is a stable mirror of the
[encore.moe v2 API](https://api-v2.encore.moe/_docs/scalar):

- `_meta/index.json` contains the API server and language list.
- `_meta/openapi.json` contains the OpenAPI document used for discovery.
- `<language>/<resource>/index.json` is the resource's list endpoint.
- `<language>/<resource>/<id>.json` is a documented detail endpoint.
- `<language>/_manifest.json` records route coverage and detail counts.

The scheduled spider discovers languages and documented endpoints from the API.
Existing paths remain stable between updates; paths change only when the upstream API
adds or removes resources.
