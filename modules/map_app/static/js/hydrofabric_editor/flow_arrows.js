// Flow-direction arrows along each flowpath, shared by the tools that show
// direction. They point from a line's first vertex to its last (its
// digitized direction), flipped for flowpaths reversed by patches.

export const ARROW_IMAGE = "hfe-flow-arrow";

// Add the arrow image (an SDF, so icon-color tints it) to the map.
export function ensureArrowImage(map) {
  if (!map.hasImage(ARROW_IMAGE)) {
    map.addImage(ARROW_IMAGE, arrowImage(32), { sdf: true, pixelRatio: 2 });
  }
}

// Add the arrow layer to `tool`'s map (removed with the tool's other layers).
export function addFlowArrows(tool, id, color) {
  const { flowpaths, minZoom } = tool.config;
  ensureArrowImage(tool.map);
  tool.addLayer({
    id,
    type: "symbol",
    source: flowpaths.source,
    "source-layer": flowpaths.sourceLayer,
    minzoom: minZoom,
    layout: {
      "symbol-placement": "line",
      "symbol-spacing": 60,
      "icon-image": ARROW_IMAGE,
      "icon-size": ["interpolate", ["linear"], ["zoom"], 9, 0.6, 14, 1],
      "icon-allow-overlap": true,
      "icon-ignore-placement": true,
      "icon-rotation-alignment": "map",
    },
    paint: { "icon-color": color, "icon-halo-color": "#ffffff", "icon-halo-width": 1 },
  });
}

// Point the arrows of the flowpaths numbered in `reversed` the other way.
export function setReversedArrows(map, id, reversed) {
  const numbers = [...reversed];
  map.setLayoutProperty(
    id,
    "icon-rotate",
    numbers.length ? ["case", ["in", ["id"], ["literal", numbers]], 180, 0] : 0
  );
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
