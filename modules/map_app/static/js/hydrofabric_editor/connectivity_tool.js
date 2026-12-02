// Connectivity tool: draws each flowpath's flow direction, shows where a
// hovered flowpath drains (a line from its last point to the first point of
// its downstream flowpath, by toid rather than geometry), and lets a flowpath
// be re-pointed by dragging from it to another flowpath. Drops snap to the
// target's first (most upstream) point and record a set_downstream patch.

import { EMPTY_COLLECTION, MATCH_NONE, MapTool } from "./map_tool.js";
import { screenDistance } from "./geometry.js";
import { setDownstreamPatch } from "./patches.js";

const COLORS = {
  arrows: "#0b4f8a",
  source: "#ffb000",
  target: "#2fbf71",
  invalid: "#e5484d",
  hover: "#ffb000",
  patched: "#d63384",
  drag: "#2fbf71",
};

const ARROW_IMAGE = "hfe-flow-arrow";
const OVERLAY = "hfe-conn-overlay";
const L = {
  arrows: "hfe-conn-arrows",
  source: "hfe-conn-source",
  target: "hfe-conn-target",
  dashed: "hfe-conn-lines-dashed",
  solid: "hfe-conn-lines-solid",
  points: "hfe-conn-points",
};

export class ConnectivityTool extends MapTool {
  static id = "connectivity";
  static label = "Connectivity";
  help =
    "Arrows show each flowpath's direction. Hover a flowpath to see where it drains " +
    "(its toid). To change that, press on a flowpath and drag to the flowpath it " +
    "should drain into; the line snaps to that flowpath's upstream end. Pink lines " +
    "are connections you've changed.";

  #hover = null; // { number, features: [...] } drawn for the hovered flowpath
  #overlay = { hover: [], drag: [], patched: [] };

  setup() {
    const { flowpaths, minZoom } = this.config;
    if (!this.map.hasImage(ARROW_IMAGE)) {
      this.map.addImage(ARROW_IMAGE, arrowImage(32), { sdf: true, pixelRatio: 2 });
    }
    this.addSource(OVERLAY, { type: "geojson", data: EMPTY_COLLECTION });

    const fpLayer = (id, paint, extra = {}) =>
      this.addLayer({
        id,
        source: flowpaths.source,
        "source-layer": flowpaths.sourceLayer,
        minzoom: minZoom,
        ...extra,
        paint,
      });
    fpLayer(
      L.source,
      { "line-color": COLORS.source, "line-width": 5, "line-opacity": 0.8 },
      { type: "line", filter: MATCH_NONE, layout: { "line-cap": "round" } }
    );
    fpLayer(
      L.target,
      { "line-color": COLORS.target, "line-width": 5, "line-opacity": 0.8 },
      { type: "line", filter: MATCH_NONE, layout: { "line-cap": "round" } }
    );
    // Arrow glyphs along each line, pointing from its first vertex to its
    // last: the flowpath's digitized direction.
    fpLayer(
      L.arrows,
      { "icon-color": COLORS.arrows, "icon-halo-color": "#ffffff", "icon-halo-width": 1 },
      {
        type: "symbol",
        layout: {
          "symbol-placement": "line",
          "symbol-spacing": 60,
          "icon-image": ARROW_IMAGE,
          "icon-size": ["interpolate", ["linear"], ["zoom"], 9, 0.6, 14, 1],
          "icon-allow-overlap": true,
          "icon-ignore-placement": true,
          "icon-rotation-alignment": "map",
        },
      }
    );

    this.addLayer({
      id: L.dashed,
      type: "line",
      source: OVERLAY,
      filter: ["in", ["get", "kind"], ["literal", ["hover", "patched"]]],
      layout: { "line-cap": "round" },
      paint: {
        "line-color": ["match", ["get", "kind"], "patched", COLORS.patched, COLORS.hover],
        "line-width": 2.5,
        "line-dasharray": [1.5, 1.5],
      },
    });
    this.addLayer({
      id: L.solid,
      type: "line",
      source: OVERLAY,
      filter: ["==", ["get", "kind"], "drag"],
      layout: { "line-cap": "round" },
      paint: {
        "line-color": ["case", ["get", "valid"], COLORS.drag, COLORS.invalid],
        "line-width": 3,
      },
    });
    this.addLayer({
      id: L.points,
      type: "circle",
      source: OVERLAY,
      filter: ["==", ["geometry-type"], "Point"],
      paint: {
        "circle-radius": ["match", ["get", "kind"], "snap", 7, 5],
        "circle-color": [
          "match",
          ["get", "kind"],
          "patched", COLORS.patched,
          "snap", ["case", ["get", "valid"], COLORS.drag, COLORS.invalid],
          COLORS.hover,
        ],
        "circle-stroke-color": "#ffffff",
        "circle-stroke-width": 1.5,
      },
    });

    this.on("mousemove", (e) => this.#onMouseMove(e));
    this.on("mouseout", () => this.#clearHover());
    this.on("mousedown", (e) => this.#onPress(e));
    this.on("touchstart", (e) => this.#onPress(e));
  }

  teardown() {
    this.#hover = null;
    this.#overlay = { hover: [], drag: [], patched: [] };
  }

  // Redraw the connections changed by patches (and the hovered one, whose
  // downstream may have just changed).
  refresh() {
    const { ids } = this.config;
    const patched = [];
    for (const [id, to] of this.editor.state.downstream) {
      if (to == null) continue;
      const from = this.editor.flowpathEnds(ids.flowpathNumber(id));
      const into = this.editor.flowpathEnds(ids.flowpathNumber(to));
      if (from && into) {
        patched.push(line(from.end, into.start, { kind: "patched" }));
        patched.push(point(into.start, { kind: "patched" }));
      }
    }
    this.#overlay.patched = patched;
    if (this.#hover) {
      const hover = this.#hover;
      this.#hover = null;
      this.#showHover(hover);
    } else {
      this.#render();
    }
  }

  #render() {
    const { hover, drag, patched } = this.#overlay;
    this.setData(OVERLAY, { type: "FeatureCollection", features: [...patched, ...hover, ...drag] });
  }

  // The downstream flowpath number of a flowpath, after patches:
  // { number (null if terminal), patched }.
  #downstream(number, feature) {
    const { ids, flowpaths } = this.config;
    const edits = this.editor.state.downstream;
    const id = ids.flowpath(number);
    if (edits.has(id)) {
      const to = edits.get(id);
      return { number: to == null ? null : ids.flowpathNumber(to), patched: true };
    }
    return { number: flowpaths.downstreamOf(feature) ?? null, patched: false };
  }

  #onMouseMove(e) {
    if (this.dragging) return;
    if (this.map.getZoom() < this.config.minZoom) {
      this.#clearHover();
      return;
    }
    const hit = this.editor.nearestFlowpath(e.point, this.config.hitRadius);
    this.map.getCanvas().style.cursor = hit ? "crosshair" : "";
    if (!hit) {
      this.#clearHover();
    } else if (hit.number !== this.#hover?.number) {
      this.#showHover(hit);
    }
  }

  #showHover(hit) {
    const { ids } = this.config;
    this.#hover = hit;
    const id = ids.flowpath(hit.number);
    const down = this.#downstream(hit.number, hit.features[0]);
    const ends = this.editor.flowpathEnds(hit.number);
    const into = down.number != null ? this.editor.flowpathEnds(down.number) : null;

    this.#overlay.hover =
      ends && into
        ? [line(ends.end, into.start, { kind: "hover" }), point(into.start, { kind: "hover" })]
        : [];
    this.#highlight(hit.number, down.number);
    this.#render();

    const edited = down.patched ? " (edited)" : "";
    if (down.number == null) {
      this.editor.setStatus(`${id} is terminal: it has no downstream flowpath${edited}.`);
    } else {
      const downId = ids.flowpath(down.number);
      this.editor.setStatus(
        into
          ? `${id} drains into ${downId}${edited}. Drag from it to reconnect.`
          : `${id} drains into ${downId}${edited}, which isn't loaded in view.`
      );
    }
  }

  #clearHover() {
    if (!this.#hover || this.dragging) return;
    this.#hover = null;
    this.#overlay.hover = [];
    this.#highlight(null, null);
    this.#render();
    this.map.getCanvas().style.cursor = "";
  }

  #highlight(sourceNumber, targetNumber, targetValid = true) {
    const byId = (n) => (n == null ? MATCH_NONE : ["==", ["id"], n]);
    this.map.setFilter(L.source, byId(sourceNumber));
    this.map.setFilter(L.target, byId(targetNumber));
    this.map.setPaintProperty(
      L.target,
      "line-color",
      targetValid ? COLORS.target : COLORS.invalid
    );
  }

  #onPress(e) {
    if (this.map.getZoom() < this.config.minZoom) return;
    const source = this.editor.nearestFlowpath(e.point, this.config.hitRadius);
    const sourceEnds = source && this.editor.flowpathEnds(source.number);
    if (!sourceEnds) return; // not on a flowpath: let the map pan

    const { ids } = this.config;
    const sourceId = ids.flowpath(source.number);
    const current = this.#downstream(source.number, source.features[0]);
    this.#overlay.hover = [];
    let target = null;

    const onMove = (moveEvent) => {
      target = this.#snapTarget(moveEvent.point, source, current);
      const end = target?.start ?? moveEvent.lngLat.toArray();
      const valid = Boolean(target?.valid);
      this.#overlay.drag = [line(sourceEnds.end, end, { kind: "drag", valid })];
      if (target) this.#overlay.drag.push(point(target.start, { kind: "snap", valid }));
      this.#highlight(source.number, target?.number ?? null, valid);
      this.#render();
      this.editor.setStatus(
        target?.message ?? `Connecting ${sourceId} — drag to the flowpath it should drain into.`,
        target && !valid ? "warn" : "info"
      );
    };

    const onEnd = (endEvent) => {
      this.#overlay.drag = [];
      this.#hover = null;
      this.#highlight(null, null);
      this.#render();
      if (!endEvent) {
        this.editor.setStatus("Connection cancelled.");
      } else if (target?.valid) {
        this.editor.stack.push(
          setDownstreamPatch({
            id: sourceId,
            from: current.number == null ? null : ids.flowpath(current.number),
            to: ids.flowpath(target.number),
          })
        );
        this.editor.setStatus(`${sourceId} now drains into ${ids.flowpath(target.number)}.`, "ok");
      } else if (target) {
        this.editor.setStatus(target.message, "warn");
      }
    };

    this.startDrag(e, onMove, onEnd);
  }

  // The flowpath a connection dragged to screen point p snaps to: the one
  // under the cursor, else the one whose first point is within snapRadius.
  // Returns { number, start, valid, message } or null.
  #snapTarget(p, source, current) {
    const { hitRadius, snapRadius, ids, flowpaths } = this.config;
    let best = null;
    const hit = this.editor.nearestFlowpath(p, hitRadius, source.number);
    if (hit) {
      const ends = this.editor.flowpathEnds(hit.number);
      if (ends) best = { number: hit.number, start: ends.start, feature: hit.features[0] };
    }
    if (!best) {
      let bestDistance = snapRadius;
      for (const [number, features] of this.editor.renderedFlowpaths(p, snapRadius)) {
        if (number === source.number) continue;
        const ends = this.editor.flowpathEnds(number);
        if (!ends) continue;
        const d = screenDistance(this.map.project(ends.start), p);
        if (d <= bestDistance) {
          bestDistance = d;
          best = { number, start: ends.start, feature: features[0] };
        }
      }
    }
    if (!best) return null;

    const sourceId = ids.flowpath(source.number);
    const targetId = ids.flowpath(best.number);
    let valid = true;
    let message = `Drop to make ${sourceId} drain into ${targetId}.`;
    if (best.number === current.number) {
      valid = false;
      message = `${sourceId} already drains into ${targetId}.`;
    } else if (flowpaths.isUpstreamOf?.(best.feature, source.features[0])) {
      valid = false;
      message = `${targetId} is upstream of ${sourceId} (in the original network); connecting them would make a loop.`;
    }
    return { ...best, valid, message };
  }
}

function point(coordinates, properties) {
  return { type: "Feature", geometry: { type: "Point", coordinates }, properties };
}

function line(a, b, properties) {
  return { type: "Feature", geometry: { type: "LineString", coordinates: [a, b] }, properties };
}

// A chevron pointing along +x (the direction of travel for line-placed
// symbols), as an SDF-able alpha mask so icon-color can tint it.
function arrowImage(size) {
  const canvas = document.createElement("canvas");
  canvas.width = canvas.height = size;
  const ctx = canvas.getContext("2d");
  ctx.strokeStyle = "#000";
  ctx.lineWidth = size * 0.16;
  ctx.lineCap = "round";
  ctx.lineJoin = "round";
  ctx.beginPath();
  ctx.moveTo(size * 0.32, size * 0.18);
  ctx.lineTo(size * 0.68, size * 0.5);
  ctx.lineTo(size * 0.32, size * 0.82);
  ctx.stroke();
  const { data } = ctx.getImageData(0, 0, size, size);
  return { width: size, height: size, data };
}
