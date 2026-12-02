// Reverse flow tool: draws each flowpath's direction and reverses a
// flowpath's geometry when it's clicked, recording a reverse_flowpath patch
// (clicking a reversed one again restores it). Connectivity is unchanged; the
// Connectivity tool rewires that. The editor's right-click menu does the same
// from any tool.

import { addFlowArrows, setReversedArrows } from "./flow_arrows.js";
import { MATCH_NONE, MapTool } from "./map_tool.js";

const COLORS = {
  arrows: "#0b4f8a",
  hover: "#ffb000",
  reversed: "#d63384",
};

const L = {
  reversed: "hfe-rev-reversed",
  hover: "hfe-rev-hover",
  arrows: "hfe-rev-arrows",
};

export class ReverseFlowTool extends MapTool {
  static id = "reverse-flow";
  static label = "Reverse flow";
  help =
    "Arrows show each flowpath's direction. Click a flowpath to reverse it (its " +
    "geometry, so its upstream end becomes the other end); click it again to undo. " +
    "Pink flowpaths are reversed. Where they drain is unchanged: use Connectivity for " +
    "that. You can also right-click a flowpath with any tool.";

  legend = [
    { swatch: "arrow", color: COLORS.arrows, label: "Flow direction" },
    { swatch: "line", color: COLORS.reversed, label: "Reversed flowpath" },
    { swatch: "line", color: COLORS.hover, label: "Click to reverse" },
  ];

  #hover = null; // number of the hovered flowpath

  setup() {
    const { flowpaths, minZoom } = this.config;
    const lineLayer = (id, color, width) =>
      this.addLayer({
        id,
        type: "line",
        source: flowpaths.source,
        "source-layer": flowpaths.sourceLayer,
        minzoom: minZoom,
        filter: MATCH_NONE,
        layout: { "line-cap": "round" },
        paint: { "line-color": color, "line-width": width, "line-opacity": 0.8 },
      });
    lineLayer(L.reversed, COLORS.reversed, 4);
    lineLayer(L.hover, COLORS.hover, 6);
    addFlowArrows(this, L.arrows, COLORS.arrows);

    this.on("mousemove", (e) => this.#onMouseMove(e));
    this.on("mouseout", () => this.#setHover(null));
    this.on("click", (e) => this.#onClick(e));
  }

  teardown() {
    this.#hover = null;
  }

  refresh() {
    const { ids } = this.config;
    const reversed = [...this.editor.state.reversed].map(ids.flowpathNumber);
    this.map.setFilter(
      L.reversed,
      reversed.length ? ["in", ["id"], ["literal", reversed]] : MATCH_NONE
    );
    setReversedArrows(this.map, L.arrows, reversed);
    if (this.#hover != null) this.#describe(this.#hover);
  }

  #hit(e) {
    if (this.map.getZoom() < this.config.minZoom) return null;
    return this.editor.nearestFlowpath(e.point, this.config.hitRadius);
  }

  #onMouseMove(e) {
    this.#setHover(this.#hit(e)?.number ?? null);
  }

  #setHover(number) {
    if (number === this.#hover) return;
    this.#hover = number;
    this.map.setFilter(L.hover, number == null ? MATCH_NONE : ["==", ["id"], number]);
    this.map.getCanvas().style.cursor = number == null ? "" : "pointer";
    if (number != null) this.#describe(number);
  }

  #describe(number) {
    const id = this.config.ids.flowpath(number);
    this.editor.setStatus(
      this.editor.state.reversed.has(id)
        ? `${id} is reversed. Click to restore its original direction.`
        : `Click to reverse ${id}.`
    );
  }

  #onClick(e) {
    const hit = this.#hit(e);
    if (hit) this.editor.reverseFlowpath(hit.number);
  }
}
