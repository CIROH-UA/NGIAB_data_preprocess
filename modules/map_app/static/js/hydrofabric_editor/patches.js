// Hydrofabric edits as an ordered list of patches, with undo/redo.
//
// Nothing here knows about the map or the server. A patch is a plain JSON
// object; the list, in order, is what a backend applies to a hydrofabric
// geopackage. Identifiers are the hydrofabric's own strings: flowpaths as
// "wb-123", gages as their USGS site number ("10154200").
//
// Patch shapes (op -> fields):
//
//   move_gage       { gage, from, to, location }
//     Reassign a gage from flowpath `from` to flowpath `to`. In the
//     geopackage: "flowpath-attributes".gage = NULL where gage = <gage>, then
//     "flowpath-attributes".gage = <gage> where id = <to>. `location` ([lon,
//     lat], where it was dropped on `to`) is for drawing only.
//
//   set_downstream  { id, from, to }
//     Make flowpath `id` drain into flowpath `to` instead of `from` (either
//     may be null for a terminal flowpath). Downstream follows the network's
//     toid, not the geometry.

export const PATCH_FORMAT_VERSION = 1;

export function moveGagePatch({ gage, from, to, location }) {
  return { op: "move_gage", gage: String(gage), from, to, location };
}

export function setDownstreamPatch({ id, from, to }) {
  return { op: "set_downstream", id, from: from ?? null, to: to ?? null };
}

// A one-line, human-readable description of a patch.
export function describePatch(patch) {
  switch (patch.op) {
    case "move_gage":
      return `Move gage ${patch.gage}: ${patch.from ?? "?"} → ${patch.to}`;
    case "set_downstream":
      return `Connect ${patch.id} → ${patch.to ?? "(terminal)"} (was ${patch.from ?? "terminal"})`;
    default:
      return `${patch.op} ${JSON.stringify(patch)}`;
  }
}

// The net effect of a list of patches, for drawing them over the unpatched
// base data:
//   gages:      Map gage -> { flowpath, location }   where each moved gage now is
//   downstream: Map flowpath -> downstream flowpath  (null = terminal)
export function deriveState(patches) {
  const gages = new Map();
  const downstream = new Map();
  for (const patch of patches) {
    if (patch.op === "move_gage") {
      gages.set(patch.gage, { flowpath: patch.to, location: patch.location ?? null });
    } else if (patch.op === "set_downstream") {
      downstream.set(patch.id, patch.to);
    }
  }
  return { gages, downstream };
}

// Patches already saved to the backend, then this session's edits with an
// undo cursor. Undo/redo only walk the unsaved edits. Fires "change" whenever
// anything changes.
export class PatchStack extends EventTarget {
  constructor(saved = []) {
    super();
    this.saved = [...saved];
    this.edits = [];
    this.cursor = 0; // edits[0, cursor) are applied; the rest can be redone
  }

  // Every patch currently in effect, oldest first.
  get applied() {
    return [...this.saved, ...this.unsaved];
  }

  // This session's applied edits, i.e. what Save sends.
  get unsaved() {
    return this.edits.slice(0, this.cursor);
  }

  get canUndo() {
    return this.cursor > 0;
  }

  get canRedo() {
    return this.cursor < this.edits.length;
  }

  push(patch) {
    this.edits.splice(this.cursor); // a new edit drops the redo history
    this.edits.push(patch);
    this.cursor++;
    this.#changed();
  }

  undo() {
    if (!this.canUndo) return null;
    this.cursor--;
    this.#changed();
    return this.edits[this.cursor];
  }

  redo() {
    if (!this.canRedo) return null;
    this.cursor++;
    this.#changed();
    return this.edits[this.cursor - 1];
  }

  // The unsaved edits were written by the backend: they become the baseline.
  markSaved() {
    this.saved.push(...this.unsaved);
    this.edits = [];
    this.cursor = 0;
    this.#changed();
  }

  setSaved(patches) {
    this.saved = [...patches];
    this.#changed();
  }

  discard() {
    this.edits = [];
    this.cursor = 0;
    this.#changed();
  }

  #changed() {
    this.dispatchEvent(new Event("change"));
  }
}
