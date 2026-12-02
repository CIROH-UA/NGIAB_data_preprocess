# Hydrofabric editor

A MapLibre panel for editing a NextGen hydrofabric on the map. Edits are kept
as an ordered list of JSON **patches** with undo/redo. A backend applies them
to a geopackage, so the backend can be swapped out. Plain ES modules with no
dependencies beyond a `maplibregl.Map`.

```js
import { HydrofabricEditor } from "./hydrofabric_editor/index.js";

const editor = new HydrofabricEditor({
  map,                                   // has the flowpath + gage vector sources
  container: document.getElementById("editor-panel"),
  config: { /* see DEFAULT_CONFIG in editor.js */ },
  backend: {
    load: async () => [],                // patches already applied
    save: async (patches) => {},         // apply these (throw to reject)
    clear: async () => {},               // forget the saved patches
  },
  onClose: () => {},                     // the panel's Back button
});
editor.open();
```

`hydrofabric_editor_app.js` shows the configuration for the NGIAB map app's
tiles. `editor.exportPatches()` (also the panel's "Download patches" button)
gives `{ version, patches }`.

## Patches

| op | fields | meaning |
| --- | --- | --- |
| `move_gage` | `gage`, `from`, `to`, `location` | Move gage `gage` (USGS site number, e.g. `"10154200"`) from flowpath `from` to `to` (`"wb-123"`). `location` is where it was dropped, for drawing only. |
| `set_downstream` | `id`, `from`, `to` | Make flowpath `id` drain into flowpath `to` instead of `from` (`null` = terminal). |

The Python side is `modules/data_processing/hydrofabric_patches.py`. In the
NGIAB app, saved patches never modify the CONUS hydrofabric. They're kept in a
log and applied to everything subset from it, in order:

- `set_downstream` patches are applied to a copy of the network graph, which
  decides which features a subset contains. While there are any, the map
  highlights upstreams from that graph, not the tiles' upstream index.
- `move_gage` patches decide which catchment a gage input resolves to, and
  are written into each subset's `flowpath-attributes.gage`.

## Tools

- **Move gage** draws hydrofabric gages and their USGS-reported locations,
  joined by a dashed line. Drag a gage onto another flowpath to move it.
- **Connectivity** draws flow-direction arrows. Hovering a flowpath links its
  last point to the first point of its downstream flowpath (by `toid`). Drag
  from one flowpath to another to reconnect it; the drag snaps to the
  target's first point.

New tools subclass `MapTool` (`map_tool.js`) and are passed in `tools`.
