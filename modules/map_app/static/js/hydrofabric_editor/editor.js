// Hydrofabric editor: a panel of map tools whose edits are kept as an
// ordered list of patches (see patches.js) with undo/redo, saved through a
// pluggable backend.
//
// Self-contained so it can be lifted into another MapLibre app. It needs:
//   map        a maplibregl.Map with the flowpath and gage vector sources
//   container  an element to render the panel into
//   config     how to read those sources (see DEFAULT_CONFIG and README.md)
//   backend    optional { load(): Promise<patch[]>, save(patches): Promise,
//              clear(): Promise, nextNexusIds(): Promise<{terminal, coastal}>,
//              drainsInto(patches, from, into): Promise<boolean> }
//              (each optional; save rejects to refuse; nextNexusIds gives the
//              first unused "tnx-N"/"cnx-N" ids after the saved patches;
//              drainsInto checks loops against the whole network when the
//              loaded tiles can't, see drainsIntoNow)
//   onClose    optional, called when the panel's Back button is pressed

import { lineEnds, nearestOnFeatures } from "./geometry.js";
import { ConnectivityTool } from "./connectivity_tool.js";
import { LegendControl } from "./legend.js";
import { MoveGageTool } from "./move_gage_tool.js";
import {
  PATCH_FORMAT_VERSION,
  PatchStack,
  deriveState,
  describePatch,
  reverseFlowpathPatch,
} from "./patches.js";
import { ReverseFlowTool } from "./reverse_flow_tool.js";

export const DEFAULT_TOOLS = [MoveGageTool, ConnectivityTool, ReverseFlowTool];

export const DEFAULT_CONFIG = {
  // Tools only act at or above this zoom, where flowpaths are distinguishable.
  minZoom: 9,
  // How close (px) the cursor must be to a flowpath to pick it.
  hitRadius: 8,
  // How close (px) a dragged connection snaps to a flowpath's first point.
  snapRadius: 24,
  flowpaths: {
    source: "flowpaths",
    sourceLayer: "flowpaths",
    // Rendered layers hit-tested to find flowpaths under the cursor.
    queryLayers: ["flowpaths"],
    // Feature -> the hydrofabric id of what it drains into: a flowpath
    // ("wb-N") or a terminal/coastal nexus ("tnx-N", "cnx-N"), or null.
    downstreamOf: (feature) => feature.properties.toid ? `wb-${feature.properties.toid}` : null,
    // Optional (a, b) -> whether flowpath feature a is upstream of b in the
    // unedited network. Lets loop checks skip along the network without
    // every flowpath on the way being loaded.
    isUpstreamOf: null,
  },
  gages: {
    source: "gages",
    sourceLayer: "gages",
    siteOf: (feature) => String(feature.properties.site),
    // The same as siteOf, as a style expression (to filter the gage layer).
    siteExpression: ["to-string", ["get", "site"]],
    // Feature -> the number of the flowpath the gage is on.
    flowpathOf: (feature) => feature.properties.flowpath,
  },
  // Flowpath number (the vector tile feature id) <-> hydrofabric id.
  ids: {
    flowpath: (number) => `wb-${number}`,
    flowpathNumber: (id) => Number(String(id).replace(/^wb-/, "")),
  },
  // Optional site -> [lon, lat] of the gage's USGS-reported location.
  usgsLocation: null,
};

export class HydrofabricEditor extends EventTarget {
  constructor({ map, container, config = {}, backend = null, tools = DEFAULT_TOOLS, onClose = null }) {
    super();
    this.map = map;
    this.container = container;
    this.config = {
      ...DEFAULT_CONFIG,
      ...config,
      flowpaths: { ...DEFAULT_CONFIG.flowpaths, ...config.flowpaths },
      gages: { ...DEFAULT_CONFIG.gages, ...config.gages },
      ids: { ...DEFAULT_CONFIG.ids, ...config.ids },
    };
    this.backend = backend;
    this.onClose = onClose;
    this.stack = new PatchStack();
    this.tools = tools.map((Tool) => new Tool(this));
    this.activeTool = null;
    this.isOpen = false;
    // Entries in the menu shown on right-clicking a flowpath, with any tool:
    // { label(id, editor) -> string, run(number, editor) }. Add to it to
    // extend the menu.
    this.flowpathActions = [
      {
        label: (id, editor) =>
          editor.state.reversed.has(id) ? "Restore original direction" : "Reverse flow direction",
        run: (number, editor) => editor.reverseFlowpath(number),
      },
    ];

    this.#state = null;
    this.#ends = new Map();
    this.#features = new Map();
    this.#remoteChecks = new Map();
    this.stack.addEventListener("change", () => {
      this.#state = null;
      this.#remoteChecks = new Map(); // answers were for the old patches
      if (this.activeTool?.active) this.activeTool.refresh();
      this.#renderHistory();
      this.dispatchEvent(new Event("change"));
    });
    this.#buildPanel();
  }

  #state;
  #ends;
  #features;
  #remoteChecks;
  #ui = {};
  #savedLoaded = false;
  #menu = null;
  #legend = new LegendControl();
  #viewDirty = false;
  #mapListeners = [];

  // The net effect of every applied patch (see deriveState).
  get state() {
    return (this.#state ??= deriveState(this.stack.applied));
  }

  async open() {
    if (this.isOpen) return;
    this.isOpen = true;
    this.container.hidden = false;
    this.#listen("moveend", () => {
      this.#viewDirty = true;
      this.#ends.clear();
      this.#checkZoom();
    });
    // Tiles for a new view arrive after moveend; redraw once they're in.
    this.#listen("idle", () => {
      if (!this.#viewDirty) return;
      this.#viewDirty = false;
      this.#ends.clear();
      if (this.activeTool?.active) this.activeTool.refresh();
    });
    this.#listen("contextmenu", this.#onContextMenu);
    this.#listen("movestart", () => this.#closeMenu());
    document.addEventListener("keydown", this.#onKey);
    document.addEventListener("mousedown", this.#onDocumentPress, true);
    this.map.addControl(this.#legend, "bottom-left");
    this.selectTool((this.activeTool ?? this.tools[0]).constructor.id);
    this.#checkZoom();
    this.#renderHistory();

    if (this.backend?.load && !this.#savedLoaded) {
      try {
        this.stack.setSaved(await this.backend.load());
        this.#savedLoaded = true;
      } catch (err) {
        this.setStatus(`Couldn't load saved changes: ${err.message}`, "error");
      }
    }
  }

  close() {
    if (!this.isOpen) return;
    this.activeTool?.deactivate();
    for (const [event, handler] of this.#mapListeners) this.map.off(event, handler);
    this.#mapListeners = [];
    this.#closeMenu();
    this.map.removeControl(this.#legend);
    document.removeEventListener("keydown", this.#onKey);
    document.removeEventListener("mousedown", this.#onDocumentPress, true);
    this.container.hidden = true;
    this.isOpen = false;
  }

  selectTool(id) {
    const tool = this.tools.find((t) => t.constructor.id === id);
    if (!tool) return;
    this.#closeMenu();
    if (this.activeTool?.active) this.activeTool.deactivate();
    this.activeTool = tool;
    if (this.isOpen) tool.activate();
    for (const button of this.#ui.toolButtons) {
      button.setAttribute("aria-pressed", String(button.dataset.tool === id));
      button.classList.toggle("btn-active", button.dataset.tool === id);
    }
    this.#ui.help.textContent = tool.help ?? "";
    this.#legend.show(tool.constructor.label, tool.legend);
    const controls = tool.controls?.() ?? [];
    this.#ui.controls.replaceChildren(...controls);
    this.#ui.controls.hidden = !controls.length;
    this.setStatus("");
  }

  // Redraw the active tool, e.g. once data it uses (USGS locations) arrives.
  refresh() {
    if (this.activeTool?.active) this.activeTool.refresh();
  }

  setStatus(text, kind = "info") {
    this.#ui.status.textContent = text;
    this.#ui.status.dataset.kind = kind;
    this.#ui.status.hidden = !text;
  }

  async save() {
    const patches = this.stack.unsaved;
    if (!patches.length) return;
    if (!this.backend?.save) {
      this.setStatus("No backend to save to; download the patches instead.", "warn");
      return;
    }
    this.#ui.save.disabled = true;
    this.setStatus(`Saving ${patches.length} change(s)…`);
    try {
      await this.backend.save(patches);
      this.stack.markSaved();
      this.setStatus(`Saved ${patches.length} change(s).`, "ok");
    } catch (err) {
      this.setStatus(`Save failed: ${err.message}`, "error");
    } finally {
      this.#renderHistory();
    }
  }

  // Forget every saved patch (asks the backend to as well).
  async clearSaved() {
    if (!this.stack.saved.length || !this.backend?.clear) return;
    try {
      await this.backend.clear();
      this.stack.setSaved([]);
      this.setStatus("Cleared the saved changes.", "ok");
    } catch (err) {
      this.setStatus(`Clearing saved changes failed: ${err.message}`, "error");
    }
  }

  // Reverse a flowpath's direction, or restore it if it's reversed.
  reverseFlowpath(number) {
    const id = this.config.ids.flowpath(number);
    const restoring = this.state.reversed.has(id);
    this.stack.push(reverseFlowpathPatch({ id }));
    this.setStatus(
      restoring ? `Restored ${id}'s original direction.` : `Reversed ${id}'s direction.`,
      "ok"
    );
  }

  // The id for a new terminal ("tnx-N") or coastal ("cnx-N") nexus: the next
  // after the backend's (which counts the saved patches) and this session's.
  async nextNexusId(type) {
    const prefix = { terminal: "tnx", coastal: "cnx" }[type];
    let next = 1;
    if (this.backend?.nextNexusIds) {
      next = Number((await this.backend.nextNexusIds())[type].split("-")[1]);
    }
    for (const patch of [...this.stack.saved, ...this.stack.edits]) {
      if (patch.op === "add_nexus" && patch.id.startsWith(`${prefix}-`)) {
        next = Math.max(next, Number(patch.id.split("-")[1]) + 1);
      }
    }
    return `${prefix}-${next}`;
  }

  // The applied patches as a JSON document.
  exportPatches() {
    return { version: PATCH_FORMAT_VERSION, patches: this.stack.applied };
  }

  // ---- Flowpath lookups shared by the tools ----------------------------------

  #project = (lngLat) => this.map.project(lngLat);
  #unproject = (pt) => this.map.unproject([pt.x, pt.y]).toArray();

  // Rendered flowpath features within `radius` px of screen point p, grouped
  // by flowpath number. Pieces are clipped to tiles.
  renderedFlowpaths(p, radius) {
    const box = [
      [p.x - radius, p.y - radius],
      [p.x + radius, p.y + radius],
    ];
    const layers = this.config.flowpaths.queryLayers.filter((id) => this.map.getLayer(id));
    const groups = new Map();
    for (const feature of this.map.queryRenderedFeatures(box, { layers })) {
      if (feature.id == null) continue;
      this.#remember(feature);
      if (!groups.has(feature.id)) groups.set(feature.id, []);
      groups.get(feature.id).push(feature);
    }
    return groups;
  }

  // The flowpath nearest screen point p within `radius` px (other than
  // `exclude`), as { number, distance, lngLat (nearest point on it),
  // features }, or null.
  nearestFlowpath(p, radius, exclude = null) {
    let best = null;
    for (const [number, features] of this.renderedFlowpaths(p, radius)) {
      if (number === exclude) continue;
      const hit = nearestOnFeatures(p, features, this.#project, this.#unproject);
      if (hit && hit.distance <= radius && (!best || hit.distance < best.distance)) {
        best = { number, features, ...hit };
      }
    }
    return best;
  }

  // Every loaded piece of a flowpath, from all tiles (not just on screen).
  flowpathFeatures(number) {
    const { source, sourceLayer } = this.config.flowpaths;
    return this.map.querySourceFeatures(source, {
      sourceLayer,
      filter: ["==", ["id"], number],
    });
  }

  // A flowpath's feature ({ id, properties }) from this session's cache or the
  // loaded tiles, or null.
  flowpathFeature(number) {
    if (!this.#features.has(number)) {
      const [feature] = this.flowpathFeatures(number);
      if (!feature) return null;
      this.#remember(feature);
    }
    return this.#features.get(number);
  }

  // Keep a flowpath's attributes (not its tile geometry) for loop checks
  // after its tiles are unloaded.
  #remember(feature) {
    if (!this.#features.has(feature.id)) {
      this.#features.set(feature.id, { id: feature.id, properties: feature.properties });
    }
  }

  // Whether flowpath `from` drains, eventually, into flowpath `into` in the
  // network as currently edited (the applied patches over the tiles' toids):
  // true, false, or null when a flowpath on the way isn't loaded. Connecting
  // `into` to drain into `from` would make a loop exactly when this is true.
  drainsInto(from, into) {
    const { ids, flowpaths } = this.config;
    const edited = this.state.downstream;
    const featureOf = (id) => this.flowpathFeature(ids.flowpathNumber(id));
    const seen = new Set();
    let at = from;
    while (at !== into) {
      if (!at?.startsWith("wb-")) return false; // left the network
      if (seen.has(at)) return false; // an existing loop that skips `into`
      seen.add(at);
      if (edited.has(at)) {
        at = edited.get(at);
        continue;
      }
      const feature = featureOf(at);
      if (!feature) return null;
      if (!flowpaths.isUpstreamOf) {
        at = flowpaths.downstreamOf(feature);
        continue;
      }
      // Follow the unedited network to the first flowpath on the way that
      // matters: `into`, or one whose downstream was edited. The ones it
      // passes through are nested, so the first is upstream of the rest.
      const stops = [];
      for (const id of [into, ...edited.keys()]) {
        const stop = featureOf(id);
        if (!stop) return null;
        if (flowpaths.isUpstreamOf(feature, stop)) stops.push([id, stop]);
      }
      if (!stops.length) return false; // reaches the outlet untouched
      [at] = stops.find(([, a]) => stops.every(([, b]) => a === b || flowpaths.isUpstreamOf(a, b))) ?? stops[0];
    }
    return true;
  }

  // drainsInto, asking the backend when the loaded tiles can't tell: true or
  // false, undefined while the backend is being asked (a "checked" event
  // fires when it answers), or null if it can't be asked or failed.
  drainsIntoNow(from, into) {
    const local = this.drainsInto(from, into);
    if (local !== null || !this.backend?.drainsInto) return local;
    const check = this.#remoteCheck(from, into);
    return check.done ? check.value : undefined;
  }

  // drainsIntoNow, waiting for the backend if it's being asked.
  async whenDrainsInto(from, into) {
    const now = this.drainsIntoNow(from, into);
    return now === undefined ? this.#remoteCheck(from, into).promise : now;
  }

  #remoteCheck(from, into) {
    const key = `${from} ${into}`;
    let check = this.#remoteChecks.get(key);
    if (!check) {
      check = { done: false, value: null };
      check.promise = this.backend
        .drainsInto(this.stack.applied, from, into)
        .then((drains) => Boolean(drains))
        .catch((err) => {
          console.warn(`Couldn't check whether ${from} drains into ${into}:`, err);
          return null;
        })
        .then((value) => {
          Object.assign(check, { done: true, value });
          this.dispatchEvent(new Event("checked"));
          return value;
        });
      this.#remoteChecks.set(key, check);
    }
    return check;
  }

  // A flowpath's first (upstream) and last (downstream) points ({ start,
  // end } as [lon, lat]), swapped if a patch reversed it, or null if its
  // tiles aren't loaded.
  flowpathEnds(number) {
    if (!this.#ends.has(number)) {
      const ends = lineEnds(this.flowpathFeatures(number), this.#project);
      if (!ends) return null; // not cached: it may load later
      this.#ends.set(number, ends);
    }
    const ends = this.#ends.get(number);
    return this.state.reversed.has(this.config.ids.flowpath(number))
      ? { start: ends.end, end: ends.start }
      : ends;
  }

  // ---- Flowpath right-click menu ----------------------------------------------

  #onContextMenu = (e) => {
    this.#closeMenu();
    if (this.activeTool?.dragging || this.map.getZoom() < this.config.minZoom) return;
    const hit = this.nearestFlowpath(e.point, this.config.hitRadius);
    if (!hit || !this.flowpathActions.length) return;
    e.preventDefault();
    e.originalEvent?.preventDefault();

    const id = this.config.ids.flowpath(hit.number);
    const menu = document.createElement("div");
    menu.className = "hfe-menu";
    menu.setAttribute("role", "menu");
    const title = document.createElement("div");
    title.className = "hfe-menu-title";
    title.textContent = id;
    menu.append(title);
    for (const action of this.flowpathActions) {
      const item = document.createElement("button");
      item.type = "button";
      item.className = "hfe-menu-item";
      item.setAttribute("role", "menuitem");
      item.textContent = action.label(id, this);
      item.addEventListener("click", () => {
        this.#closeMenu();
        action.run(hit.number, this);
      });
      menu.append(item);
    }

    const container = this.map.getContainer();
    container.append(menu);
    // Keep it inside the map.
    const x = Math.min(e.point.x, container.clientWidth - menu.offsetWidth - 4);
    const y = Math.min(e.point.y, container.clientHeight - menu.offsetHeight - 4);
    menu.style.left = `${Math.max(0, x)}px`;
    menu.style.top = `${Math.max(0, y)}px`;
    this.#menu = menu;
    menu.querySelector(".hfe-menu-item")?.focus();
  };

  #closeMenu() {
    this.#menu?.remove();
    this.#menu = null;
  }

  // A press anywhere outside the menu closes it.
  #onDocumentPress = (e) => {
    if (this.#menu && !this.#menu.contains(e.target)) this.#closeMenu();
  };

  // ---- Panel -----------------------------------------------------------------

  #listen(event, handler) {
    this.map.on(event, handler);
    this.#mapListeners.push([event, handler]);
  }

  #checkZoom() {
    if (this.map.getZoom() < this.config.minZoom) {
      this.setStatus(`Zoom in further (to level ${this.config.minZoom}+) to edit.`, "warn");
    } else if (this.#ui.status.dataset.kind === "warn" && /^Zoom in/.test(this.#ui.status.textContent)) {
      this.setStatus("");
    }
  }

  #onKey = (e) => {
    if (e.target.closest?.("input, textarea, select, [contenteditable]")) return;
    const mod = e.ctrlKey || e.metaKey;
    const key = e.key.toLowerCase();
    if (mod && key === "z" && !e.shiftKey) {
      e.preventDefault();
      this.stack.undo();
    } else if (mod && (key === "y" || (key === "z" && e.shiftKey))) {
      e.preventDefault();
      this.stack.redo();
    } else if (e.key === "Escape") {
      if (this.#menu) this.#closeMenu();
      else this.activeTool?.cancel();
    }
  };

  #buildPanel() {
    const el = (tag, props = {}, ...children) => {
      const node = Object.assign(document.createElement(tag), props);
      node.append(...children);
      return node;
    };
    const ui = this.#ui;

    const back = el("button", { type: "button", className: "btn btn-sm btn-ghost hfe-back", textContent: "← Back" });
    back.addEventListener("click", () => {
      this.close();
      this.onClose?.();
    });

    ui.toolButtons = this.tools.map((tool) => {
      const button = el("button", {
        type: "button",
        className: "btn btn-sm join-item hfe-tool",
        textContent: tool.constructor.label,
      });
      button.dataset.tool = tool.constructor.id;
      button.addEventListener("click", () => this.selectTool(tool.constructor.id));
      return button;
    });

    ui.help = el("p", { className: "hfe-help" });
    ui.controls = el("div", { className: "hfe-controls", hidden: true });
    ui.status = el("div", { className: "hfe-status", hidden: true });
    ui.status.setAttribute("role", "status");

    ui.undo = el("button", { type: "button", className: "btn btn-sm hfe-undo", textContent: "↶ Undo", title: "Undo (Ctrl+Z)" });
    ui.redo = el("button", { type: "button", className: "btn btn-sm hfe-redo", textContent: "↷ Redo", title: "Redo (Ctrl+Shift+Z)" });
    ui.undo.addEventListener("click", () => this.stack.undo());
    ui.redo.addEventListener("click", () => this.stack.redo());

    ui.list = el("ol", { className: "hfe-patches" });
    ui.empty = el("p", { className: "hfe-empty", textContent: "No changes yet." });

    ui.save = el("button", { type: "button", className: "btn btn-primary btn-sm hfe-save" });
    ui.save.addEventListener("click", () => this.save());
    ui.discard = el("button", { type: "button", className: "btn btn-soft btn-sm hfe-discard", textContent: "Discard unsaved" });
    ui.discard.addEventListener("click", () => {
      if (confirm("Discard all unsaved hydrofabric changes?")) this.stack.discard();
    });
    ui.clear = el("button", { type: "button", className: "btn btn-soft btn-error btn-sm hfe-clear", textContent: "Clear saved", hidden: !this.backend?.clear });
    ui.clear.addEventListener("click", () => {
      if (confirm("Remove all saved hydrofabric changes? They will no longer be applied.")) {
        this.clearSaved();
      }
    });
    ui.download = el("button", { type: "button", className: "btn btn-soft btn-sm hfe-download", textContent: "Download patches" });
    ui.download.addEventListener("click", () => this.#download());

    this.container.classList.add("hfe");
    this.container.replaceChildren(
      el("div", { className: "hfe-header" }, back, el("h2", { textContent: "Modify Hydrofabric" })),
      el("section", { className: "hfe-section" },
        el("div", { className: "join hfe-tools", role: "group" }, ...ui.toolButtons),
        ui.help,
        ui.controls,
        ui.status),
      el("section", { className: "hfe-section" },
        el("div", { className: "hfe-history-header" },
          el("h3", { textContent: "Changes" }),
          el("div", { className: "hfe-history-buttons" }, ui.undo, ui.redo)),
        ui.empty,
        ui.list,
        el("div", { className: "hfe-actions" }, ui.save, ui.discard, ui.download, ui.clear)),
    );
    this.container.hidden = true;
    this.#renderHistory();
  }

  // The patch list: saved (muted), unsaved, then undone (struck through).
  #renderHistory() {
    const ui = this.#ui;
    const { saved, edits, cursor } = this.stack;
    const item = (patch, state) => {
      const li = document.createElement("li");
      li.className = `hfe-patch hfe-patch-${state}`;
      li.textContent = describePatch(patch);
      li.title = { saved: "Saved", unsaved: "Not saved yet", undone: "Undone (redo to restore)" }[state];
      return li;
    };
    ui.list.replaceChildren(
      ...saved.map((p) => item(p, "saved")),
      ...edits.map((p, i) => item(p, i < cursor ? "unsaved" : "undone"))
    );
    ui.empty.hidden = saved.length + edits.length > 0;
    ui.undo.disabled = !this.stack.canUndo;
    ui.redo.disabled = !this.stack.canRedo;
    const unsaved = this.stack.unsaved.length;
    ui.save.textContent = unsaved ? `Save ${unsaved} change${unsaved > 1 ? "s" : ""}` : "Saved";
    ui.save.disabled = !unsaved;
    ui.discard.disabled = !edits.length;
    ui.download.disabled = !saved.length && !unsaved;
    ui.clear.disabled = !saved.length;
  }

  #download() {
    const blob = new Blob([JSON.stringify(this.exportPatches(), null, 2)], {
      type: "application/json",
    });
    const url = URL.createObjectURL(blob);
    const link = Object.assign(document.createElement("a"), {
      href: url,
      download: "hydrofabric_patches.json",
    });
    link.click();
    URL.revokeObjectURL(url);
  }
}
