// Base class for editor tools: tracks the sources, layers and map listeners a
// tool adds so deactivate() takes them all back off the map.

export const EMPTY_COLLECTION = Object.freeze({ type: "FeatureCollection", features: [] });

// A filter that matches nothing.
export const MATCH_NONE = ["==", ["literal", 1], 0];

export class MapTool {
  // Subclasses set: static id, static label, a `help` string, and optionally
  // `legend` entries for what they draw (see legend.js).
  constructor(editor) {
    this.editor = editor;
    this.map = editor.map;
    this.config = editor.config;
    this.active = false;
    this.#listeners = [];
    this.#layers = [];
    this.#sources = [];
  }

  #listeners;
  #layers;
  #sources;

  // map.on(event, handler) or map.on(event, layerId(s), handler), undone on deactivate.
  on(event, ...args) {
    if (Array.isArray(args[0])) {
      for (const layerId of args[0]) this.on(event, layerId, args[1]);
      return;
    }
    this.map.on(event, ...args);
    this.#listeners.push([event, ...args]);
  }

  addSource(id, spec) {
    this.map.addSource(id, spec);
    this.#sources.push(id);
  }

  addLayer(spec, beforeId) {
    this.map.addLayer(spec, beforeId);
    this.#layers.push(spec.id);
  }

  setData(sourceId, data) {
    this.map.getSource(sourceId)?.setData(data);
  }

  activate() {
    this.active = true;
    this.setup();
    this.refresh();
  }

  deactivate() {
    this.cancel();
    this.teardown();
    for (const [event, ...args] of this.#listeners) this.map.off(event, ...args);
    for (const id of this.#layers.reverse()) if (this.map.getLayer(id)) this.map.removeLayer(id);
    for (const id of this.#sources.reverse()) if (this.map.getSource(id)) this.map.removeSource(id);
    this.#listeners = [];
    this.#layers = [];
    this.#sources = [];
    this.map.getCanvas().style.cursor = "";
    this.active = false;
  }

  // Hooks for subclasses.
  setup() {}
  teardown() {}
  // Redraw from the map's loaded tiles and the current patches.
  refresh() {}
  // Abandon any gesture in progress (Escape).
  cancel() {
    this.#stopDrag?.(null);
  }

  get dragging() {
    return this.#stopDrag !== null;
  }

  #stopDrag = null;

  // Whether a mousedown/touchstart map event can start a drag: a left button
  // press or a single touch (a right press opens the editor's menu instead).
  static isDragPress(e) {
    if (e.type === "touchstart") return e.points?.length === 1;
    return (e.originalEvent?.button ?? 0) === 0;
  }

  // Start a press-and-drag gesture from a mousedown/touchstart map event:
  // stops the map panning and routes moves to onMove(e) and the release to
  // onEnd(e) (e is null when the drag was cancelled).
  startDrag(e, onMove, onEnd) {
    if (!MapTool.isDragPress(e)) return false;
    const isTouch = e.type === "touchstart";
    e.preventDefault();
    const moveEvent = isTouch ? "touchmove" : "mousemove";
    const endEvent = isTouch ? "touchend" : "mouseup";
    const stop = (endEvt) => {
      this.map.off(moveEvent, onMove);
      this.map.off(endEvent, stop);
      this.#stopDrag = null;
      onEnd(endEvt);
    };
    this.map.on(moveEvent, onMove);
    this.map.on(endEvent, stop);
    this.#stopDrag = stop;
    return true;
  }
}
