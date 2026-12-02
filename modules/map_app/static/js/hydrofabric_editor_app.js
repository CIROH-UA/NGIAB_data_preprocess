// Wires the reusable hydrofabric editor (./hydrofabric_editor/) into this
// app: the Modify Hydrofabric button swaps the sidebar for the editor panel,
// and patches are loaded from / saved to the Flask backend. Saved patches
// never change the CONUS hydrofabric; they're applied to what's subset from
// it, and their connectivity edits switch the map's upstream highlight to the
// backend's patched network graph (setUpstreamsFromGraph in main.js).
//
// Module script, so it runs after the classic scripts; uses their globals
// map, HIDDEN_FILTER and resultsState (main.js, map_layers.js,
// results_viewer.js), gageSiteNumber (main.js) and DomainSearch
// (domain_search.js).

import { HydrofabricEditor, PATCH_FORMAT_VERSION } from "./hydrofabric_editor/index.js";

async function requestJson(url, options) {
  const response = await fetch(url, options);
  const data = await response.json().catch(() => ({}));
  if (!response.ok) throw new Error(data.error || `${response.status} ${response.statusText}`);
  return data;
}

// The saved patches, saving more, and clearing them.
const backend = {
  async load() {
    return (await requestJson("/hydrofabric_patches")).patches;
  },
  async clear() {
    return requestJson("/hydrofabric_patches", { method: "DELETE" });
  },
  async nextNexusIds() {
    return requestJson("/hydrofabric_next_nexus_ids");
  },
  // Whether flowpath `from` drains into `into` with `patches` (every patch in
  // effect) applied, checked against the whole network graph.
  async drainsInto(patches, from, into) {
    const result = await requestJson("/hydrofabric_drains_into", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ patches, from, into }),
    });
    return result.drains;
  },
  async save(patches) {
    return requestJson("/hydrofabric_patches", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ version: PATCH_FORMAT_VERSION, patches }),
    });
  },
};

// Terminal nexus numbers start here; flowpath (and so nex-) numbers stay below.
const TERMINAL_NEXUS_MIN = 1_000_000_000;

// How the editor reads this app's vector tiles (see map_layers.js).
const editorConfig = {
  flowpaths: {
    source: "flowpaths",
    sourceLayer: "flowpaths",
    queryLayers: ["flowpaths-hover"],
    // toid is the number of the downstream nexus. nex-N always drains into
    // wb-N, so for those it's also the downstream flowpath's; terminal
    // nexuses (tnx-N) are numbered from TERMINAL_NEXUS_MIN.
    downstreamOf: (feature) => {
      const toid = feature.properties.toid;
      if (!toid) return null;
      return toid >= TERMINAL_NEXUS_MIN ? `tnx-${toid}` : `wb-${toid}`;
    },
    // The tiles' preorder index: b's upstreams are the flowpaths with
    // upstream_id in (b.upstream_id, b.upstream_id + b.num_upstreams].
    isUpstreamOf: (a, b) => {
      const lo = b.properties.upstream_id;
      const id = a.properties.upstream_id;
      return id > lo && id <= lo + b.properties.num_upstreams;
    },
  },
  gages: {
    source: "gages",
    sourceLayer: "gages",
    siteOf: (feature) => gageSiteNumber(feature),
    // hl_uri is "gages-<site>"
    siteExpression: ["slice", ["get", "hl_uri"], "gages-".length],
    flowpathOf: (feature) => feature.properties.id,
  },
  usgsLocation: (site) => {
    const info = DomainSearch.siteInfo(site);
    return info ? [info.lon, info.lat] : null;
  },
};

let editor = null;

const hasConnectivityEdits = (patches) => patches.some((p) => p.op === "set_downstream");

function sidebar() {
  return document.getElementById("sidebar");
}

function updateButton() {
  const badge = document.getElementById("hydrofabric-unsaved-badge");
  const unsaved = editor?.stack.unsaved.length ?? 0;
  badge.textContent = `${unsaved} unsaved`;
  badge.hidden = !unsaved;
}

function openEditor() {
  if (resultsState.originalPaint) {
    alert("Clear the t-route results from the map before modifying the hydrofabric.");
    return;
  }
  if (!editor) {
    editor = new HydrofabricEditor({
      map,
      container: document.getElementById("hydrofabric-editor"),
      config: editorConfig,
      backend,
      onClose: closeEditor,
    });
    editor.addEventListener("change", () => {
      updateButton();
      setUpstreamsFromGraph(hasConnectivityEdits(editor.stack.saved));
    });
  }
  sidebar().classList.add("editing-hydrofabric");
  sidebar().scrollTop = 0;
  // Domain selection by clicking is off while editing (see main.js), and the
  // editor draws its own gages.
  window.hydrofabricEditing = true;
  map.setFilter("conus_gages", HIDDEN_FILTER);
  editor.open();
  // USGS-reported gage locations come from the domain search's site list.
  DomainSearch.loadCatalog().then(() => editor.refresh());
}

function closeEditor() {
  sidebar().classList.remove("editing-hydrofabric");
  window.hydrofabricEditing = false;
  const showGages = document.getElementById("gages__input").checked;
  map.setFilter("conus_gages", showGages ? null : HIDDEN_FILTER);
  updateButton();
}

document.addEventListener("DOMContentLoaded", async () => {
  document.getElementById("modify-hydrofabric-button").addEventListener("click", openEditor);
  try {
    setUpstreamsFromGraph(hasConnectivityEdits(await backend.load()));
  } catch (error) {
    console.error("Couldn't load saved hydrofabric edits:", error);
  }
});
