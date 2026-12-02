// Screen-space geometry helpers for the editor tools. Coordinates are
// [lng, lat] arrays; `project` maps one to a screen point {x, y} (e.g.
// (c) => map.project(c)).

// The coordinate arrays of a (Multi)LineString feature.
export function featureLines(feature) {
  const { type, coordinates } = feature.geometry;
  if (type === "LineString") return [coordinates];
  if (type === "MultiLineString") return coordinates;
  return [];
}

const dist = (a, b) => Math.hypot(a.x - b.x, a.y - b.y);

// Nearest point to p on segment ab: { distance, point, t } with t in [0, 1].
function nearestOnSegment(p, a, b) {
  const dx = b.x - a.x;
  const dy = b.y - a.y;
  const len2 = dx * dx + dy * dy;
  const t = len2 ? Math.max(0, Math.min(1, ((p.x - a.x) * dx + (p.y - a.y) * dy) / len2)) : 0;
  const point = { x: a.x + t * dx, y: a.y + t * dy };
  return { distance: dist(p, point), point, t };
}

// Nearest point to screen point p on a screen polyline:
// { distance, point, segment, t }.
export function nearestOnPolyline(p, pts) {
  let best = { distance: Infinity, point: pts[0], segment: 0, t: 0 };
  for (let i = 0; i < pts.length - 1; i++) {
    const hit = nearestOnSegment(p, pts[i], pts[i + 1]);
    if (hit.distance < best.distance) best = { ...hit, segment: i };
  }
  if (pts.length === 1) best.distance = dist(p, pts[0]);
  return best;
}

// Nearest point on any of the features' lines to screen point p, as
// { distance (px), lngLat: [lng, lat] }, or null. `unproject` maps a screen
// point back to [lng, lat].
export function nearestOnFeatures(p, features, project, unproject) {
  let best = null;
  for (const feature of features) {
    for (const line of featureLines(feature)) {
      if (!line.length) continue;
      const hit = nearestOnPolyline(p, line.map(project));
      if (!best || hit.distance < best.distance) {
        best = { distance: hit.distance, point: hit.point };
      }
    }
  }
  return best && { distance: best.distance, lngLat: unproject(best.point) };
}

// The first and last coordinates of a line that vector tiles may have cut
// into pieces (one per tile, overlapping by the tile buffer, possibly with
// duplicates from tiles of other zooms), as { start, end } or null.
//
// A piece's start is a tile cut, not the line's real start, when another
// piece runs through it without starting there too; likewise for ends. The
// real start and end are the endpoints no other piece runs through.
// Relies on the source keeping the line's vertex order (upstream first for
// hydrofabric flowpaths).
export function lineEnds(features, project, tolerance = 3) {
  const lines = features.flatMap(featureLines).filter((line) => line.length >= 2);
  if (!lines.length) return null;
  if (lines.length === 1) return { start: lines[0][0], end: lines[0].at(-1) };

  const screen = lines.map((line) => line.map(project));
  const endpoint = (i, which) => (which === "start" ? screen[i][0] : screen[i].at(-1));
  const isCut = (i, which) => {
    const p = endpoint(i, which);
    return screen.some(
      (line, j) =>
        j !== i &&
        dist(endpoint(j, which), p) > tolerance &&
        nearestOnPolyline(p, line).distance <= tolerance
    );
  };
  const find = (which) => {
    const i = lines.findIndex((_, i) => !isCut(i, which));
    return i >= 0 ? i : 0;
  };
  return { start: lines[find("start")][0], end: lines[find("end")].at(-1) };
}

export function screenDistance(a, b) {
  return dist(a, b);
}
