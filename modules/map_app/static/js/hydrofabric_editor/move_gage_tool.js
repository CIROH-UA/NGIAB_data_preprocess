// Move gage tool: shows each hydrofabric gage next to its USGS-reported
// location, joined by a dashed line, and lets a hydrofabric gage be dragged
// onto another flowpath. A drop records a move_gage patch.

import { EMPTY_COLLECTION, MATCH_NONE, MapTool } from "./map_tool.js";
import { moveGagePatch } from "./patches.js";

const COLORS = {
  hydrofabric: "#1f6feb",
  moved: "#d63384",
  usgs: "#f08c00",
  link: "#f08c00",
  valid: "#2fbf71",
  invalid: "#e5484d",
};

// Gage dot radius (px) by zoom: small when zoomed out, where gages crowd
// together, and big enough to grab easily at editing zooms.
const radius = (extra = 0) => [
  "interpolate", ["linear"], ["zoom"],
  5, 2.5 + extra / 3,
  9, 6 + extra,
  13, 9 + extra,
];

const OVERLAY = "hfe-gage-overlay";
const DRAG = "hfe-gage-drag";
const L = {
  link: "hfe-gage-links",
  usgs: "hfe-gage-usgs",
  target: "hfe-gage-target",
  base: "hfe-gage-hydrofabric",
  moved: "hfe-gage-moved",
  ghost: "hfe-gage-ghost",
};

export class MoveGageTool extends MapTool {
  static id = "move-gage";
  static label = "Move gage";
  help =
    "Blue dots are gages where the hydrofabric puts them; orange rings are where USGS " +
    "reports them, joined by a dashed line. Drag a blue dot onto another flowpath to " +
    "move the gage there; it snaps to that flowpath's downstream end. Pink dots are gages you've moved.";

  legend = [
    { swatch: "dot", color: COLORS.hydrofabric, label: "Gage (hydrofabric)" },
    { swatch: "dot", color: COLORS.moved, label: "Moved gage" },
    { swatch: "ring", color: COLORS.usgs, label: "USGS-reported location" },
    { swatch: "dashed", color: COLORS.link, label: "Gage to its USGS location" },
    { swatch: "line", color: COLORS.valid, label: "Drop target" },
    { swatch: "line", color: COLORS.invalid, label: "Can't drop here" },
  ];

  // site -> { flowpath: "wb-N", location: [lon, lat], moved } for the gages
  // in the loaded tiles plus any moved ones; rebuilt by refresh().
  gages = new Map();
  // "wb-N" -> site, for the same gages.
  flowpathGage = new Map();

  setup() {
    const { flowpaths, gages } = this.config;
    this.addSource(OVERLAY, { type: "geojson", data: EMPTY_COLLECTION });
    this.addSource(DRAG, { type: "geojson", data: EMPTY_COLLECTION });

    this.addLayer({
      id: L.target,
      type: "line",
      source: flowpaths.source,
      "source-layer": flowpaths.sourceLayer,
      filter: MATCH_NONE,
      layout: { "line-cap": "round" },
      paint: { "line-color": COLORS.valid, "line-width": 6, "line-opacity": 0.8 },
    });
    this.addLayer({
      id: L.link,
      type: "line",
      source: OVERLAY,
      filter: ["==", ["get", "kind"], "link"],
      paint: { "line-color": COLORS.link, "line-width": 1.5, "line-dasharray": [2, 2] },
    });
    this.addLayer({
      id: L.usgs,
      type: "circle",
      source: OVERLAY,
      filter: ["==", ["get", "kind"], "usgs"],
      paint: {
        "circle-radius": radius(-2),
        "circle-color": "rgba(0,0,0,0)",
        "circle-stroke-color": COLORS.usgs,
        "circle-stroke-width": ["interpolate", ["linear"], ["zoom"], 5, 1, 9, 2],
      },
    });
    this.addLayer({
      id: L.base,
      type: "circle",
      source: gages.source,
      "source-layer": gages.sourceLayer,
      filter: MATCH_NONE, // set by refresh() to hide moved gages
      paint: {
        "circle-radius": radius(),
        "circle-color": COLORS.hydrofabric,
        "circle-stroke-color": "#ffffff",
        "circle-stroke-width": ["interpolate", ["linear"], ["zoom"], 5, 1, 9, 2],
      },
    });
    this.addLayer({
      id: L.moved,
      type: "circle",
      source: OVERLAY,
      filter: ["==", ["get", "kind"], "moved"],
      paint: {
        "circle-radius": radius(),
        "circle-color": COLORS.moved,
        "circle-stroke-color": "#ffffff",
        "circle-stroke-width": ["interpolate", ["linear"], ["zoom"], 5, 1, 9, 2],
      },
    });
    this.addLayer({
      id: L.ghost,
      type: "circle",
      source: DRAG,
      paint: {
        "circle-radius": radius(1),
        "circle-color": ["case", ["get", "valid"], COLORS.valid, COLORS.invalid],
        "circle-opacity": 0.85,
        "circle-stroke-color": "#ffffff",
        "circle-stroke-width": ["interpolate", ["linear"], ["zoom"], 5, 1, 9, 2],
      },
    });

    const draggable = [L.base, L.moved];
    this.on("mouseenter", draggable, (e) => this.#onHover(e));
    this.on("mouseleave", draggable, () => {
      if (!this.dragging) this.map.getCanvas().style.cursor = "";
    });
    this.on("mousedown", draggable, (e) => this.#onPress(e));
    this.on("touchstart", draggable, (e) => this.#onPress(e));
  }

  // The site number of a gage feature from either draggable layer.
  #siteOf(feature) {
    return feature.layer.id === L.moved
      ? feature.properties.gage
      : this.config.gages.siteOf(feature);
  }

  refresh() {
    const { gages: gageConfig, ids, usgsLocation } = this.config;
    const moved = this.editor.state.gages;

    this.gages = new Map();
    for (const feature of this.map.querySourceFeatures(gageConfig.source, {
      sourceLayer: gageConfig.sourceLayer,
    })) {
      const site = gageConfig.siteOf(feature);
      if (this.gages.has(site)) continue; // features repeat across tiles
      this.gages.set(site, {
        flowpath: ids.flowpath(gageConfig.flowpathOf(feature)),
        location: feature.geometry.coordinates,
        moved: false,
      });
    }
    for (const [site, { flowpath, location }] of moved) {
      const base = this.gages.get(site);
      this.gages.set(site, { flowpath, location: location ?? base?.location, moved: true });
    }

    this.flowpathGage = new Map();
    const features = [];
    for (const [site, { flowpath, location, moved }] of this.gages) {
      this.flowpathGage.set(flowpath, site);
      if (!location) continue;
      if (moved) {
        features.push(point(location, { kind: "moved", gage: site, flowpath }));
      }
      const usgs = usgsLocation?.(site);
      if (usgs) {
        features.push(point(usgs, { kind: "usgs", gage: site }));
        features.push({
          type: "Feature",
          geometry: { type: "LineString", coordinates: [usgs, location] },
          properties: { kind: "link", gage: site },
        });
      }
    }
    this.setData(OVERLAY, { type: "FeatureCollection", features });

    // Moved gages are drawn from the overlay instead of the tiles.
    this.map.setFilter(
      L.base,
      moved.size
        ? ["!", ["in", gageConfig.siteExpression, ["literal", [...moved.keys()]]]]
        : null
    );
  }

  #onHover(e) {
    if (this.dragging) return;
    this.map.getCanvas().style.cursor = "pointer";
    const site = this.#siteOf(e.features[0]);
    const gage = this.gages.get(site);
    this.editor.setStatus(
      `Gage ${site} on ${gage?.flowpath ?? "?"}${gage?.moved ? " (moved)" : ""}. ` +
        "Drag it onto another flowpath to move it."
    );
  }

  #onPress(e) {
    if (!MapTool.isDragPress(e)) return;
    if (this.map.getZoom() < this.config.minZoom) {
      this.editor.setStatus("Zoom in further to move gages.", "warn");
      return;
    }
    const site = this.#siteOf(e.features[0]);
    const from = this.gages.get(site)?.flowpath ?? null;
    let target = null;

    const onMove = (moveEvent) => {
      this.map.getCanvas().style.cursor = "grabbing";
      target = this.#dropTarget(moveEvent.point, site, from);
      this.map.setFilter(L.target, target ? ["==", ["id"], target.number] : MATCH_NONE);
      if (target) {
        this.map.setPaintProperty(
          L.target,
          "line-color",
          target.valid ? COLORS.valid : COLORS.invalid
        );
      }
      const at = target?.lngLat ?? moveEvent.lngLat.toArray();
      this.setData(DRAG, {
        type: "FeatureCollection",
        features: [point(at, { valid: Boolean(target?.valid) })],
      });
      this.editor.setStatus(
        target ? target.message : `Moving gage ${site} — drop it on a flowpath.`,
        target && !target.valid ? "warn" : "info"
      );
    };

    const onEnd = (endEvent) => {
      this.map.getCanvas().style.cursor = "";
      this.map.setFilter(L.target, MATCH_NONE);
      this.setData(DRAG, EMPTY_COLLECTION);
      if (!endEvent) {
        this.editor.setStatus("Move cancelled.");
      } else if (target?.valid) {
        this.editor.stack.push(
          moveGagePatch({ gage: site, from, to: target.flowpath, location: target.lngLat })
        );
        this.editor.setStatus(`Moved gage ${site} from ${from} to ${target.flowpath}.`, "ok");
      } else if (target) {
        this.editor.setStatus(target.message, "warn");
      }
    };

    this.startDrag(e, onMove, onEnd);
  }

  // The flowpath a gage dropped at screen point p would land on, snapped to
  // its last (most downstream) point, where a gage measures everything the
  // flowpath carries, and whether the move is allowed.
  #dropTarget(p, site, from) {
    const hit = this.editor.nearestFlowpath(p, this.config.hitRadius);
    if (!hit) return null;
    const flowpath = this.config.ids.flowpath(hit.number);
    const occupant = this.flowpathGage.get(flowpath);
    let valid = true;
    let message = `Drop to move gage ${site} to ${flowpath}.`;
    if (flowpath === from) {
      valid = false;
      message = `Gage ${site} is already on ${flowpath}.`;
    } else if (occupant && occupant !== site) {
      valid = false;
      message = `${flowpath} already has gage ${occupant}; move that one first.`;
    }
    const lngLat = this.editor.flowpathEnds(hit.number)?.end ?? hit.lngLat;
    return { number: hit.number, flowpath, lngLat, valid, message };
  }
}

function point(coordinates, properties) {
  return { type: "Feature", geometry: { type: "Point", coordinates }, properties };
}
