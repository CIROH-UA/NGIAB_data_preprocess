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
    nextNexusIds: async () => ({ terminal: "tnx-1", coastal: "cnx-1" }), // unused ids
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
| `add_nexus` | `id`, `type`, `location` | A new terminal (`"tnx-N"`, type `"terminal"`) or coastal (`"cnx-N"`, type `"coastal"`) nexus at `[lon, lat]`. Discarded if nothing drains into it. |
| `reverse_flowpath` | `id` | Reverse flowpath `id`'s geometry (vertex order), so it runs the other way. Connectivity is unchanged; a second one undoes it. |
| `set_downstream` | `id`, `from`, `to` | Make flowpath `id` drain into `to` instead of `from`: a flowpath (`"wb-N"`, through its inflow nexus `nex-N`) or a terminal/coastal nexus. |

The Python side is `modules/data_processing/hydrofabric_patches.py`. In the
NGIAB app, saved patches never modify the CONUS hydrofabric. They're kept in a
log and applied to everything subset from it, in order:

- `set_downstream` patches are applied to a copy of the network graph, which
  decides which features a subset contains. While there are any, the map
  highlights upstreams from that graph, not the tiles' upstream index.
- Every patch is then written into the subset's tables: toids, the nexus
  references that follow a flowpath's outlet, new and removed nexuses, and
  gages with their `gage_nex_id`, and reversed flowpath geometries (a nexus
  created at a reversed flowpath's upstream end goes at its last vertex;
  existing nexus points aren't moved). Derived attributes (hydroseq, mainstem,
  order, drainage areas) aren't recalculated.
- `move_gage` patches also decide which catchment a gage input resolves to.
- When the hydrofabric is re-downloaded, the features the patches refer to
  are compared between versions; if they differ the user is asked before
  updating, and the patches are kept in a dated file if they go ahead.

## Tools

- **Move gage** draws hydrofabric gages and their USGS-reported locations,
  joined by a dashed line. Drag a gage onto another flowpath to move it; it
  snaps to that flowpath's last (most downstream) point.
- **Connectivity** draws flow-direction arrows. Hovering a flowpath links its
  last point to the first point of its downstream flowpath (by `toid`). Drag
  from one flowpath to another to reconnect it; the drag snaps to the
  target's first point. A connection that would make a loop is refused,
  checked against the network with the edits so far (the server checks each
  edit in the same order when saving). So to reverse a chain A → B → C,
  first point A where the chain should now drain, then B → A, then C → B.
  "Add terminal/coastal nexus" places a nexus that flowpaths can be dragged
  onto to leave the network.
- **Reverse flow** draws flow-direction arrows; clicking a flowpath reverses
  its geometry (clicking again restores it). Reversed flowpaths are pink.

Right-clicking a flowpath with any tool opens a menu with the same
reverse/restore action. Its entries are `editor.flowpathActions`
(`{ label(id, editor), run(number, editor) }`), which can be extended.

While the editor is open, a legend in the map's bottom-left corner explains
what the active tool draws (click its title to collapse it).

New tools subclass `MapTool` (`map_tool.js`) and are passed in `tools`; their
`legend` entries (`{ swatch, color, label }`, see `legend.js`) fill the
legend.
