// Connectivity tool: draws each flowpath's flow direction, shows where a
// hovered flowpath drains (a line from its last point to the first point of
// its downstream flowpath, by toid rather than geometry), and lets a flowpath
// be re-pointed by dragging from it to another flowpath or to a terminal /
// coastal nexus placed with the tool's buttons. Drops snap to the target's
// first (most upstream) point, or onto the nexus, and record a set_downstream
// patch. A placed nexus nothing drains into is discarded when subsetting.

import { EMPTY_COLLECTION, MATCH_NONE, MapTool } from "./map_tool.js";
import { ARROW_IMAGE, addFlowArrows, ensureArrowImage, setReversedArrows } from "./flow_arrows.js";
import { screenDistance } from "./geometry.js";
import { addNexusPatch, setDownstreamPatch } from "./patches.js";

const COLORS = {
  arrows: "#0b4f8a",
  source: "#ffb000",
  target: "#2fbf71",
  invalid: "#e5484d",
  hover: "#ffb000",
  patched: "#d63384",
  drag: "#2fbf71",
  terminal: "#7a1f2b",
  coastal: "#0f8b8d",
};

const NEXUS_TYPES = {
  terminal: "Terminal nexus: the flowpaths draining into it leave the network.",
  coastal: "Coastal nexus: the flowpaths draining into it end at the coast.",
};

const OVERLAY = "hfe-conn-overlay";
const L = {
  arrows: "hfe-conn-arrows",
  source: "hfe-conn-source",
  target: "hfe-conn-target",
  dashed: "hfe-conn-lines-dashed",
  solid: "hfe-conn-lines-solid",
  lineArrows: "hfe-conn-line-arrows",
  points: "hfe-conn-points",
  nexuses: "hfe-conn-nexuses",
};

export class ConnectivityTool extends MapTool {
  static id = "connectivity";
  static label = "Connectivity";
  help =
    "Arrows show each flowpath's direction. Hover a flowpath to see where it drains " +
    "(its toid). To change that, press on a flowpath and drag to the flowpath it " +
    "should drain into; the line snaps to that flowpath's upstream end. To make " +
    "flowpaths leave the network, add a terminal or coastal nexus and drag them onto " +
    "it; one nothing drains into is discarded. Pink lines are connections you've changed.";

  legend = [
    { swatch: "arrow", color: COLORS.arrows, label: "Flow direction" },
    { swatch: "line", color: COLORS.source, label: "Hovered / dragged flowpath" },
    { swatch: "line", color: COLORS.target, label: "Where it drains / drop target" },
    { swatch: "line", color: COLORS.invalid, label: "Can't connect (loop)" },
    { swatch: "connection", color: COLORS.hover, label: "Where it drains" },
    { swatch: "connection", color: COLORS.patched, label: "Changed connection" },
    { swatch: "dot", color: COLORS.terminal, label: "Added terminal nexus" },
    { swatch: "dot", color: COLORS.coastal, label: "Added coastal nexus" },
  ];

  #hover = null; // { number, features: [...] } drawn for the hovered flowpath
  #overlay = { hover: [], drag: [], patched: [], nexuses: [] };
  #placing = null; // nexus type being placed, until the map is clicked
  #controls = null;

  // Buttons shown under the tool's help.
  controls() {
    this.#controls ??= Object.keys(NEXUS_TYPES).map((type) => {
      const button = document.createElement("button");
      button.type = "button";
      button.className = "btn btn-sm hfe-add-nexus";
      button.textContent = `Add ${type} nexus`;
      button.title = NEXUS_TYPES[type];
      button.addEventListener("click", () => this.#startPlacing(type));
      return button;
    });
    return this.#controls;
  }

  setup() {
    const { flowpaths, minZoom } = this.config;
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
    addFlowArrows(this, L.arrows, COLORS.arrows);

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
    // An arrow at the middle of each connection line, pointing the way it
    // drains (lines run from the upstream flowpath's end to where it drains).
    // Lines too short to fit one go without.
    ensureArrowImage(this.map);
    this.addLayer({
      id: L.lineArrows,
      type: "symbol",
      source: OVERLAY,
      filter: ["==", ["geometry-type"], "LineString"],
      layout: {
        "symbol-placement": "line-center",
        "icon-image": ARROW_IMAGE,
        "icon-size": 1.1,
        "icon-allow-overlap": true,
        "icon-ignore-placement": true,
        "icon-rotation-alignment": "map",
      },
      paint: {
        "icon-color": [
          "match",
          ["get", "kind"],
          "patched", COLORS.patched,
          "drag", ["case", ["get", "valid"], COLORS.drag, COLORS.invalid],
          COLORS.hover,
        ],
        "icon-halo-color": "#ffffff",
        "icon-halo-width": 1.5,
      },
    });
    this.addLayer({
      id: L.points,
      type: "circle",
      source: OVERLAY,
      filter: ["all", ["==", ["geometry-type"], "Point"], ["!=", ["get", "kind"], "nexus"]],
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
    // Added terminal/coastal nexuses; faded while nothing drains into them.
    this.addLayer({
      id: L.nexuses,
      type: "circle",
      source: OVERLAY,
      filter: ["==", ["get", "kind"], "nexus"],
      paint: {
        "circle-radius": 8,
        "circle-color": ["match", ["get", "type"], "coastal", COLORS.coastal, COLORS.terminal],
        "circle-opacity": ["case", ["get", "connected"], 1, 0.45],
        "circle-stroke-color": "#ffffff",
        "circle-stroke-width": 2.5,
      },
    });

    this.on("mousemove", (e) => this.#onMouseMove(e));
    this.on("mouseout", () => this.#clearHover());
    this.on("mousedown", (e) => this.#onPress(e));
    this.on("touchstart", (e) => this.#onPress(e));
    this.on("click", (e) => this.#onClick(e));
  }

  teardown() {
    this.#hover = null;
    this.#placing = null;
    this.#overlay = { hover: [], drag: [], patched: [], nexuses: [] };
  }

  cancel() {
    super.cancel();
    if (this.#placing) {
      this.#placing = null;
      this.map.getCanvas().style.cursor = "";
      this.editor.setStatus("Placing cancelled.");
    }
  }

  // Redraw the added nexuses and the connections changed by patches (and the
  // hovered one, whose downstream may have just changed).
  refresh() {
    const { ids } = this.config;
    const { downstream, nexuses, reversed } = this.editor.state;
    const drainsInto = new Set(downstream.values());
    setReversedArrows(this.map, L.arrows, [...reversed].map(ids.flowpathNumber));

    this.#overlay.nexuses = [...nexuses].map(([id, { type, location }]) =>
      point(location, { kind: "nexus", id, type, connected: drainsInto.has(id) })
    );

    const patched = [];
    for (const [id, to] of downstream) {
      const from = this.editor.flowpathEnds(ids.flowpathNumber(id));
      const into = this.#targetPoint(to);
      if (from && into) {
        patched.push(line(from.end, into, { kind: "patched" }));
        if (!nexuses.has(to)) patched.push(point(into, { kind: "patched" }));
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
    const { hover, drag, patched, nexuses } = this.#overlay;
    this.setData(OVERLAY, {
      type: "FeatureCollection",
      features: [...patched, ...hover, ...drag, ...nexuses],
    });
  }

  // What a flowpath drains into, after patches: { id (a hydrofabric id like
  // "wb-12" or "tnx-34", or null), patched }.
  #downstream(number, feature) {
    const { ids, flowpaths } = this.config;
    const edits = this.editor.state.downstream;
    const id = ids.flowpath(number);
    if (edits.has(id)) return { id: edits.get(id), patched: true };
    return { id: flowpaths.downstreamOf(feature) ?? null, patched: false };
  }

  // Where a connection into `id` ends: a flowpath's first point or an added
  // nexus's location, or null if that isn't known (not loaded, or an
  // existing terminal nexus, which the tiles don't place).
  #targetPoint(id) {
    if (id == null) return null;
    const nexus = this.editor.state.nexuses.get(id);
    if (nexus) return nexus.location;
    if (!id.startsWith("wb-")) return null;
    return this.editor.flowpathEnds(this.config.ids.flowpathNumber(id))?.start ?? null;
  }

  #flowpathNumber(id) {
    return id?.startsWith("wb-") ? this.config.ids.flowpathNumber(id) : null;
  }

  // ---- Placing nexuses ----

  #startPlacing(type) {
    super.cancel();
    this.#placing = type;
    this.map.getCanvas().style.cursor = "crosshair";
    this.editor.setStatus(`Click the map to place a ${type} nexus (Esc to cancel).`);
  }

  async #onClick(e) {
    const type = this.#placing;
    if (!type) return;
    this.#placing = null;
    this.map.getCanvas().style.cursor = "";
    try {
      const id = await this.editor.nextNexusId(type);
      this.editor.stack.push(addNexusPatch({ id, type, location: e.lngLat.toArray() }));
      this.editor.setStatus(
        `Added ${type} nexus ${id}. Drag flowpaths onto it; it's discarded if none drain into it.`,
        "ok"
      );
    } catch (err) {
      this.editor.setStatus(`Couldn't add a nexus: ${err.message}`, "error");
    }
  }

  // The added nexus within `radius` px of screen point p, nearest first.
  #nexusAt(p, radius) {
    let best = null;
    for (const [id, { type, location }] of this.editor.state.nexuses) {
      const d = screenDistance(this.map.project(location), p);
      if (d <= radius && (!best || d < best.distance)) best = { id, type, location, distance: d };
    }
    return best;
  }

  // ---- Hover ----

  #onMouseMove(e) {
    if (this.dragging || this.#placing) return;
    if (this.map.getZoom() < this.config.minZoom) {
      this.#clearHover();
      return;
    }
    const nexus = this.#nexusAt(e.point, this.config.hitRadius);
    if (nexus) {
      this.#clearHover();
      const count = [...this.editor.state.downstream.values()].filter((to) => to === nexus.id).length;
      this.editor.setStatus(
        count
          ? `${nexus.id} (${nexus.type}): ${count === 1 ? "1 flowpath drains" : `${count} flowpaths drain`} into it.`
          : `${nexus.id} (${nexus.type}): nothing drains into it yet, so it would be discarded.`
      );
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
    const into = this.#targetPoint(down.id);

    this.#overlay.hover =
      ends && into
        ? [line(ends.end, into, { kind: "hover" }), point(into, { kind: "hover" })]
        : [];
    this.#highlight(hit.number, this.#flowpathNumber(down.id));
    this.#render();

    const edited = down.patched ? " (edited)" : "";
    if (down.id == null) {
      this.editor.setStatus(`${id} has no downstream${edited}.`);
    } else if (!down.id.startsWith("wb-")) {
      this.editor.setStatus(
        `${id} drains into ${down.id}${edited}, out of the network. Drag from it to reconnect.`
      );
    } else {
      this.editor.setStatus(
        into
          ? `${id} drains into ${down.id}${edited}. Drag from it to reconnect.`
          : `${id} drains into ${down.id}${edited}, which isn't loaded in view.`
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

  // ---- Dragging a connection ----

  #onPress(e) {
    if (!MapTool.isDragPress(e)) return;
    if (this.#placing || this.map.getZoom() < this.config.minZoom) return;
    const source = this.editor.nearestFlowpath(e.point, this.config.hitRadius);
    const sourceEnds = source && this.editor.flowpathEnds(source.number);
    if (!sourceEnds) return; // not on a flowpath: let the map pan

    const { ids } = this.config;
    const sourceId = ids.flowpath(source.number);
    const current = this.#downstream(source.number, source.features[0]);
    this.#overlay.hover = [];
    let target = null;
    let lastMove = null;
    // Redraw when the backend answers a loop check this drag is waiting on.
    const onChecked = () => {
      if (target?.pending && lastMove) onMove(lastMove);
    };
    this.editor.addEventListener("checked", onChecked);

    const onMove = (moveEvent) => {
      lastMove = moveEvent;
      target = this.#snapTarget(moveEvent.point, source, current);
      const end = target?.point ?? moveEvent.lngLat.toArray();
      const valid = Boolean(target?.valid);
      this.#overlay.drag = [line(sourceEnds.end, end, { kind: "drag", valid })];
      if (target?.point) this.#overlay.drag.push(point(target.point, { kind: "snap", valid }));
      this.#highlight(source.number, this.#flowpathNumber(target?.id), valid);
      this.#render();
      this.editor.setStatus(
        target?.message ??
          `Connecting ${sourceId} — drag to the flowpath or nexus it should drain into.`,
        target && !valid ? "warn" : "info"
      );
    };

    const onEnd = async (endEvent) => {
      this.editor.removeEventListener("checked", onChecked);
      this.#overlay.drag = [];
      this.#hover = null;
      this.#highlight(null, null);
      this.#render();
      if (endEvent && target?.pending) {
        // Dropped before the backend answered: wait for it.
        this.editor.setStatus(`Checking ${sourceId} → ${target.id} for loops…`);
        if (await this.editor.whenDrainsInto(target.id, sourceId)) {
          this.editor.setStatus(loopMessage(sourceId, target.id), "warn");
          return;
        }
      }
      if (!endEvent) {
        this.editor.setStatus("Connection cancelled.");
      } else if (target?.valid) {
        this.editor.stack.push(setDownstreamPatch({ id: sourceId, from: current.id, to: target.id }));
        this.editor.setStatus(`${sourceId} now drains into ${target.id}.`, "ok");
      } else if (target) {
        this.editor.setStatus(target.message, "warn");
      }
    };

    this.startDrag(e, onMove, onEnd);
  }

  // What a connection dragged to screen point p snaps to: an added nexus
  // within snapRadius, else the flowpath under the cursor, else the one whose
  // first point is within snapRadius. Returns { id, point, valid, message }
  // or null; point is null (the line follows the cursor rather than snapping)
  // when the connection would make a loop, so it plainly can't be made, and
  // pending is set while the backend is still being asked.
  #snapTarget(p, source, current) {
    const { hitRadius, snapRadius, ids } = this.config;
    const sourceId = ids.flowpath(source.number);

    const nexus = this.#nexusAt(p, snapRadius);
    if (nexus) {
      const already = current.id === nexus.id;
      return {
        id: nexus.id,
        point: nexus.location,
        valid: !already,
        message: already
          ? `${sourceId} already drains into ${nexus.id}.`
          : `Drop to make ${sourceId} drain into ${nexus.type} nexus ${nexus.id}.`,
      };
    }

    let best = null;
    const hit = this.editor.nearestFlowpath(p, hitRadius, source.number);
    if (hit) {
      const ends = this.editor.flowpathEnds(hit.number);
      if (ends) best = { number: hit.number, point: ends.start };
    }
    if (!best) {
      let bestDistance = snapRadius;
      for (const [number] of this.editor.renderedFlowpaths(p, snapRadius)) {
        if (number === source.number) continue;
        const ends = this.editor.flowpathEnds(number);
        if (!ends) continue;
        const d = screenDistance(this.map.project(ends.start), p);
        if (d <= bestDistance) {
          bestDistance = d;
          best = { number, point: ends.start };
        }
      }
    }
    if (!best) return null;

    const targetId = ids.flowpath(best.number);
    let valid = true;
    let pending = false;
    let snapTo = best.point;
    let message = `Drop to make ${sourceId} drain into ${targetId}.`;
    if (targetId === current.id) {
      valid = false;
      message = `${sourceId} already drains into ${targetId}.`;
    } else {
      const loop = this.editor.drainsIntoNow(targetId, sourceId);
      if (loop) {
        valid = false;
        snapTo = null;
        message = loopMessage(sourceId, targetId);
      } else if (loop === undefined) {
        pending = true;
        message += " (Checking for loops…)";
      } else if (loop === null) {
        message += " (Couldn't reach the server to check for loops; saving will.)";
      }
    }
    return { id: targetId, point: snapTo, valid, message, pending };
  }
}

function loopMessage(sourceId, targetId) {
  return (
    `${targetId} drains into ${sourceId}, so connecting them would make a loop. ` +
    `Reconnect a flowpath between them first.`
  );
}

function point(coordinates, properties) {
  return { type: "Feature", geometry: { type: "Point", coordinates }, properties };
}

function line(a, b, properties) {
  return { type: "Feature", geometry: { type: "LineString", coordinates: [a, b] }, properties };
}
