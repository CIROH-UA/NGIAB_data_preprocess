// Hydrofabric editor: a panel of map tools whose edits are kept as an
// ordered list of patches (see patches.js) with undo/redo, saved through a
// pluggable backend.
//
// Self-contained so it can be lifted into another MapLibre app. It needs:
//   map        a maplibregl.Map with the flowpath and gage vector sources
//   container  an element to render the panel into
//   config     how to read those sources (see DEFAULT_CONFIG and README.md)
//   backend    optional { load(): Promise<patch[]>, save(patches): Promise,
//              clear(): Promise, nextNexusIds(): Promise<{terminal, coastal}> }
//              (each optional; save rejects to refuse; nextNexusIds gives the
//              first unused "tnx-N"/"cnx-N" ids after the saved patches)
//   onClose    optional, called when the panel's Back button is pressed

import { lineEnds, nearestOnFeatures } from "./geometry.js";
import { ConnectivityTool } from "./connectivity_tool.js";
import { MoveGageTool } from "./move_gage_tool.js";
import { PATCH_FORMAT_VERSION, PatchStack, deriveState, describePatch } from "./patches.js";

export const DEFAULT_TOOLS = [MoveGageTool, ConnectivityTool];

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
    // Optional (a, b) -> whether flowpath feature a is upstream of b.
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

    this.#state = null;
    this.#ends = new Map();
    this.stack.addEventListener("change", () => {
      this.#state = null;
      if (this.activeTool?.active) this.activeTool.refresh();
      this.#renderHistory();
      this.dispatchEvent(new Event("change"));
    });
    this.#buildPanel();
  }

  #state;
  #ends;
  #ui = {};
  #savedLoaded = false;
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
    document.addEventListener("keydown", this.#onKey);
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
    document.removeEventListener("keydown", this.#onKey);
    this.container.hidden = true;
    this.isOpen = false;
  }

  selectTool(id) {
    const tool = this.tools.find((t) => t.constructor.id === id);
    if (!tool) return;
    if (this.activeTool?.active) this.activeTool.deactivate();
    this.activeTool = tool;
    if (this.isOpen) tool.activate();
    for (const button of this.#ui.toolButtons) {
      button.setAttribute("aria-pressed", String(button.dataset.tool === id));
      button.classList.toggle("btn-active", button.dataset.tool === id);
    }
    this.#ui.help.textContent = tool.help ?? "";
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

  // A flowpath's first and last points ({ start, end } as [lon, lat]), or
  // null if its tiles aren't loaded.
  flowpathEnds(number) {
    if (!this.#ends.has(number)) {
      const ends = lineEnds(this.flowpathFeatures(number), this.#project);
      if (!ends) return null; // not cached: it may load later
      this.#ends.set(number, ends);
    }
    return this.#ends.get(number);
  }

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
      this.activeTool?.cancel();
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
