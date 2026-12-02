// Map and workflow-form wiring for the preprocessor UI.
// This script is loaded in <head>, so nothing here may touch the DOM at the
// top level — all lookups and listener registration happen inside the
// DOMContentLoaded handler at the bottom of the file.
// Depends on map_layers.js (loaded first) for updateIncomingStyle and HIDDEN_FILTER.

let map;
let gageHoverPopup;
let selectedGageMarker = null;

// Last divide clicked on the map (with its upstream index range and that of
// its outlet flowpath), kept so the upstream highlight can be recomputed when
// the subset type changes.
let lastClickedDivide = null;

// ---------------------------------------------------------------------------
// Workflow form
// ---------------------------------------------------------------------------

// Parse a Domain entry the way the CLI's -i does: a gage-/gages-/usgs- prefix
// (any case, - or _) is a gage, otherwise it's a catchment (cat-N, wb-N or a
// bare number). Returns { type: "gage", id: "gage-<site>", site } or
// { type: "basin", id: "cat-<n>" }, or null if it's neither.
function parseDomainInput(text) {
  const value = text.trim();
  const gage = /^(?:gages?|usgs)[-_](\d+)$/i.exec(value);
  if (gage) return { type: "gage", id: `gage-${gage[1]}`, site: gage[1] };
  const cat = /^(?:(?:cat|wb)[-_])?(\d+)$/i.exec(value);
  if (cat) return { type: "basin", id: `cat-${cat[1]}` };
  return null;
}

// The parsed Domain input (see parseDomainInput), or null.
function getDomain() {
  return parseDomainInput(document.getElementById("workflow-input").value);
}

// Fill in the Domain input (cat-<n> or gage-<site>), as when a feature is
// picked on the map.
function setWorkflowInput(value) {
  document.getElementById("workflow-input").value = value;
  updateCliCommand();
}

function updateCliPrefix() {
  const usePip = document.getElementById("runcmd-toggle").checked;
  document.getElementById("cli-prefix").textContent = usePip
    ? "python -m ngiab_data_cli"
    : "uvx ngiab-prep";
}

// Rebuild the CLI command preview from the current form state.
function updateCliCommand() {
  const workflowInput = document.getElementById("workflow-input").value.trim();

  // The prefix starts hidden (opacity 0 in css) until there is a command.
  document.getElementById("cli-prefix").style.opacity = workflowInput ? 1 : 0;

  if (!workflowInput) {
    document.getElementById("cli-command").textContent = "";
    return;
  }

  const startDate = document.getElementById("start-time").value.split("T")[0];
  const endDate = document.getElementById("end-time").value.split("T")[0];
  const domain = getDomain();
  let command = `-i ${domain?.id ?? workflowInput}`;
  // nexus is the CLI default, and gages always subset by catchment.
  if (domain?.type !== "gage" && getSubsetType() === "catchment") {
    command += " --subset_type catchment";
  }
  command += ` -sfr --start ${startDate} --end ${endDate}`;
  const models = getSelectedModels();
  if (models.length) command += ` --models ${models.join(" ")}`;
  if (!isRoutingEnabled()) command += " --no-routing";
  command += " --run";

  document.getElementById("cli-command").textContent = command;
}

// ---------------------------------------------------------------------------
// Run options (the model chain itself lives in model_picker.js)
// ---------------------------------------------------------------------------

// The Subset type radio: "nexus" (everything into the downstream nexus) or
// "catchment" (everything into the selected catchment), as the CLI's
// --subset_type takes.
function getSubsetType() {
  return document.getElementById("radio-nexus").checked ? "nexus" : "catchment";
}

function isRoutingEnabled() {
  return document.getElementById("routing-checkbox").checked;
}

// Copy the full CLI command (prefix + arguments) to the clipboard.
async function copyCliCommand() {
  let prefix = document.getElementById("cli-prefix").textContent;
  if (prefix && !prefix.endsWith(" ")) prefix += " ";
  const fullCommand = prefix + document.getElementById("cli-command").textContent;

  const button = document.getElementById("copy-to-clip");
  const copyText = button.querySelector(".copy-text");
  try {
    await navigator.clipboard.writeText(fullCommand);
    button.classList.add("copied");
    copyText.textContent = "Copied!";
    setTimeout(() => {
      button.classList.remove("copied");
      copyText.textContent = "Copy";
    }, 2000);
  } catch (error) {
    console.error("Failed to copy text:", error);
  }
}

function placeGageMarker(gageId, coordinates) {
  selectedGageMarker?.remove();
  selectedGageMarker = new maplibregl.Marker()
    .setLngLat(coordinates)
    .setPopup(new maplibregl.Popup().setHTML(`Gage ${gageId}`))
    .addTo(map);
  map.flyTo({ center: coordinates, zoom: 10, essential: true });
}

// Zoom to a gage (USGS site number) and drop a marker on it, at its
// hydrofabric location. Resolves true if the hydrofabric has the gage; if it
// doesn't and `fallback` ([lon, lat]) is given, the marker goes there instead.
async function zoomToGage(gageId, fallback) {
  if (!gageId) return false;

  try {
    const response = await fetch("/gage_location", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ gage_id: gageId }),
    });
    const data = await response.json();

    if (response.ok) {
      placeGageMarker(data.gage_id, [data.lon, data.lat]);
      return true;
    }
    console.error(data.error);
  } catch (error) {
    console.error("Error zooming to gage:", error);
  }
  if (fallback) placeGageMarker(gageId, fallback);
  return false;
}

// Zoom to a catchment ("cat-123") and select it as if it had been clicked.
// Resolves false if the hydrofabric doesn't have it.
async function zoomToCatchment(catId) {
  const response = await fetch("/catchment_location", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ cat_id: catId }),
  });
  if (!response.ok) {
    console.error((await response.json()).error);
    return false;
  }
  const { bounds } = await response.json();
  const [minX, minY, maxX, maxY] = bounds;
  map.fitBounds([[minX, minY], [maxX, maxY]], { padding: 80, maxZoom: 12 });

  // Once its tiles are in, highlight it and its upstreams like a click would.
  const num = Number(catId.replace(/^cat-/, ""));
  map.once("moveend", () => {
    map.once("idle", () => {
      const divide = map.querySourceFeatures("divides", {
        sourceLayer: "divides",
        filter: ["==", ["id"], num],
      })[0];
      // Selection is disabled while t-route results are painted, as for clicks.
      if (divide && !resultsState.originalPaint) {
        selectDivide(divide, { lng: (minX + maxX) / 2, lat: (minY + maxY) / 2 });
      }
    });
  });
  return true;
}

// ---------------------------------------------------------------------------
// Map
// ---------------------------------------------------------------------------

function initMap() {
  const protocol = new pmtiles.Protocol({ metadata: true });
  maplibregl.addProtocol("pmtiles", protocol.tile);
  maplibregl.setWorkerCount(4);

  // Same basemap as the datastream viewer.
  const styleUrl = "https://tiles.openfreemap.org/styles/liberty";

  map = new maplibregl.Map({
    container: "map",
    center: [-96, 40],
    zoom: 4,
    validateStyle: false,
  });
  // updateIncomingStyle merges the hydrofabric sources and layers into the basemap.
  map.setStyle(styleUrl, { transformStyle: updateIncomingStyle });

  // Its own class so it stacks above the results flowpath tooltip.
  gageHoverPopup = new maplibregl.Popup({
    closeButton: false,
    closeOnClick: false,
    className: "gage-popup",
    maxWidth: "320px",
  });

  // Resolving a divide's outlet flowpath needs loaded tiles, so defer clicks
  // that land before the first full load.
  map.on("click", "divides", (e) => {
    if (e.target.loaded()) return onDivideClick(e);
    e.target.once("load", () => onDivideClick(e));
  });
  map.on("mouseenter", "divides", () => {
    map.getCanvas().style.cursor = "pointer";
  });
  map.on("mouseleave", "divides", () => {
    map.getCanvas().style.cursor = "";
  });
  map.on("click", "conus_gages", onGageClick);
  map.on("mouseenter", "conus_gages", onGageMouseEnter);
  map.on("mouseleave", "conus_gages", onGageMouseLeave);
}

// Find the flowpath feature with the given id in the loaded tiles.
function queryFlowpath(flowpathId) {
  return map.querySourceFeatures("flowpaths", {
    sourceLayer: "flowpaths",
    filter: ["==", ["id"], flowpathId],
  })[0];
}

function onDivideClick(e) {
  // Selection is disabled while t-route results are painted on the flowpaths.
  if (resultsState.originalPaint) return;
  // ... and while the hydrofabric editor is open (hydrofabric_editor_app.js),
  // where presses on the map are edits.
  if (window.hydrofabricEditing) return;
  if (!e.features?.length) return;
  selectDivide(e.features[0], e.lngLat);
}

// Select a divide feature (clicked or searched for) and highlight its upstreams.
function selectDivide(divide, lngLat) {
  // The divide's outlet flowpath (toid) carries the wider upstream range used
  // for nexus subsetting.
  const outletFlowpath = queryFlowpath(divide.properties.toid);

  lastClickedDivide = {
    catId: `cat-${divide.id}`,
    lngLat,
    upstreamId: divide.properties.upstream_id,
    numUpstreams: divide.properties.num_upstreams,
    outlet: outletFlowpath && {
      upstreamId: outletFlowpath.properties.upstream_id,
      numUpstreams: outletFlowpath.properties.num_upstreams,
    },
  };

  setWorkflowInput(lastClickedDivide.catId);
  updateUpstreamHighlight();
}

// Saved hydrofabric connectivity edits (hydrofabric_editor_app.js) change
// what's upstream, which the tiles' upstream index doesn't know about; while
// there are any, upstreams come from the backend's patched network graph.
let upstreamsFromGraph = false;

function setUpstreamsFromGraph(useGraph) {
  if (useGraph === upstreamsFromGraph) return;
  upstreamsFromGraph = useGraph;
  updateUpstreamHighlight();
}

// Highlight the last clicked divide and everything upstream of it.
function updateUpstreamHighlight() {
  if (!lastClickedDivide) return;
  if (upstreamsFromGraph) highlightUpstreamsFromGraph();
  else highlightUpstreamsFromIndex();
}

// Entirely client-side: the tiles carry a preorder index where a feature's
// upstreams are exactly those with upstream_id in
// (upstream_id, upstream_id + num_upstreams].
function highlightUpstreamsFromIndex() {
  const { upstreamId, numUpstreams, outlet, lngLat } = lastClickedDivide;

  // Nexus mode subsets from the divide's outlet flowpath, which also covers
  // sibling catchments draining to the same nexus.
  const byNexus = getSubsetType() === "nexus";
  if (byNexus && !outlet) {
    console.warn("Outlet flowpath not in loaded tiles; falling back to catchment subset");
  }
  const range = (byNexus && outlet) || { upstreamId, numUpstreams };

  map.setFilter("selected-divides", ["==", "upstream_id", upstreamId]);
  map.setFilter("upstream-divides", [
    "all",
    [">", "upstream_id", range.upstreamId],
    ["<=", "upstream_id", range.upstreamId + range.numUpstreams],
    ["!=", "upstream_id", upstreamId],
  ]);

  if (range.numUpstreams === 0) {
    new maplibregl.Popup().setLngLat(lngLat).setHTML("No upstreams").addTo(map);
  }
}

// Ask the backend which catchments the subset would contain, as the
// numbers of their wb- ids (which match the divides' feature ids 1:1).
// Requests are sequenced so a slow reply can't overwrite a newer selection.
let upstreamRequestSeq = 0;
async function highlightUpstreamsFromGraph() {
  const seq = ++upstreamRequestSeq;
  const { catId, lngLat } = lastClickedDivide;
  const selected = Number(catId.replace(/^cat-/, ""));
  map.setFilter("selected-divides", ["==", ["id"], selected]);

  let ids;
  try {
    const response = await fetch("/upstream_ids", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ cat_id: catId, include_outlet: getSubsetType() === "nexus" }),
    });
    const data = await response.json();
    if (!response.ok) throw new Error(data.error);
    ids = data.ids;
  } catch (error) {
    console.error("Upstream lookup failed:", error);
    return;
  }
  if (seq !== upstreamRequestSeq) return;

  const upstreams = ids.filter((id) => id !== selected);
  map.setFilter("upstream-divides", ["in", ["id"], ["literal", upstreams]]);
  if (!upstreams.length) {
    new maplibregl.Popup().setLngLat(lngLat).setHTML("No upstreams").addTo(map);
  }
}

// USGS site number of a gage feature; its hl_uri is "gages-<site>".
function gageSiteNumber(feature) {
  return String(feature.properties.hl_uri).replace(/^gages-/, "");
}

function onGageClick(e) {
  const gageId = gageSiteNumber(e.features[0]);
  setWorkflowInput(`gage-${gageId}`);

  const usgsUrl = `https://waterdata.usgs.gov/monitoring-location/${gageId}`;
  new maplibregl.Popup()
    .setLngLat(e.lngLat)
    .setHTML(
      `Selected gage ${gageId}<br>` +
      `<a href="${usgsUrl}" target="_blank" rel="noopener noreferrer">Open USGS monitoring location</a>`
    )
    .addTo(map);
}

function escapeHtml(text) {
  return String(text).replace(/[&<>"']/g, (c) => `&#${c.charCodeAt(0)};`);
}

const formatNumber = (value, digits = 0) =>
  value.toLocaleString(undefined, { maximumFractionDigits: digits });
const formatDate = (ms) => new Date(ms).toISOString().slice(0, 10);

// Tooltip for a hydrofabric gage, filled out from the USGS site list (the
// domain search's catalog) when it has the site.
function gageTooltipHtml(feature) {
  const site = gageSiteNumber(feature);
  const info = DomainSearch.siteInfo(site);
  const rows = [];
  const row = (label, value) =>
    rows.push(`<tr><th>${label}</th><td>${value}</td></tr>`);

  let html = `<div class="gage-tooltip">`;
  if (info) {
    html += `<div class="gage-tooltip-name">${escapeHtml(info.name)}</div>`;
    const place = [info.county, info.state].filter(Boolean).map(escapeHtml).join(", ");
    html += `<div class="gage-tooltip-sub">USGS ${escapeHtml(info.no)}${place ? ` · ${place}` : ""}</div>`;
    if (info.area != null) {
      let area = `${formatNumber(info.area, 1)} mi²`;
      if (info.contribArea != null && info.contribArea !== info.area) {
        area += ` (${formatNumber(info.contribArea, 1)} contributing)`;
      }
      row("Drainage area", area);
    }
    if (info.begin || info.end) {
      const start = info.begin ? formatDate(info.begin) : "?";
      const end = info.active ? "present" : info.end ? formatDate(info.end) : "?";
      row("Flow record", `${start} – ${end}${info.active ? "" : " (not reporting)"}`);
    }
    if (info.altitude != null) {
      row("Altitude", `${formatNumber(info.altitude, 1)} ft ${escapeHtml(info.datum)}`);
    }
    if (info.huc) row("HUC-12", escapeHtml(info.huc));
  } else {
    html += `<div class="gage-tooltip-name">Gage ${escapeHtml(site)}</div>`;
  }
  if (feature.properties.id != null) row("Flowpath", `wb-${escapeHtml(feature.properties.id)}`);
  if (rows.length) html += `<table>${rows.join("")}</table>`;
  if (!info) {
    html += `<div class="gage-tooltip-note">${
      gageCatalogLoading ? "Loading USGS details…" : "Not in the USGS continuous discharge list"
    }</div>`;
  }
  html += `<div class="gage-tooltip-note">Click to select gage</div></div>`;
  return html;
}

let hoveredGage = null;
let gageCatalogLoading = false;

function onGageMouseEnter(e) {
  map.getCanvas().style.cursor = "pointer";
  const feature = e.features[0];
  hoveredGage = feature;

  // If the map is zoomed out far enough to show multiple world copies, shift
  // the popup onto the copy being pointed at.
  const coordinates = feature.geometry.coordinates.slice();
  while (Math.abs(e.lngLat.lng - coordinates[0]) > 180) {
    coordinates[0] += e.lngLat.lng > coordinates[0] ? 360 : -360;
  }

  // The USGS site list loads on first use (instant from the browser cache
  // after that); fill the tooltip in once it arrives.
  if (!DomainSearch.siteInfo(gageSiteNumber(feature)) && !gageCatalogLoading) {
    gageCatalogLoading = true;
    DomainSearch.loadCatalog().finally(() => {
      gageCatalogLoading = false;
      if (hoveredGage && gageHoverPopup.isOpen()) {
        gageHoverPopup.setHTML(gageTooltipHtml(hoveredGage));
      }
    });
  }

  gageHoverPopup.setLngLat(coordinates).setHTML(gageTooltipHtml(feature)).addTo(map);
}

function onGageMouseLeave() {
  map.getCanvas().style.cursor = "";
  hoveredGage = null;
  gageHoverPopup.remove();
}

// Zoom to the loaded results, the selected gage, or the last clicked divide.
function zoomToSelection() {
  const resultsBounds = resultsState.originalPaint && resultsData()?.bounds;
  if (resultsBounds) {
    const [minX, minY, maxX, maxY] = resultsBounds;
    map.fitBounds([[minX, minY], [maxX, maxY]], { padding: 60 });
  } else if (selectedGageMarker) {
    map.flyTo({ center: selectedGageMarker.getLngLat(), zoom: 10, essential: true });
  } else if (lastClickedDivide) {
    map.flyTo({ center: lastClickedDivide.lngLat, zoom: 10, essential: true });
  }
}

// ---------------------------------------------------------------------------
// DOM wiring
// ---------------------------------------------------------------------------

// Map-settings checkboxes and the layer each one shows/hides.
const LAYER_TOGGLES = [
  ["gages__input", "conus_gages"],
  ["camels__input", "camels"],
  ["nwm__input", "nwm_zarr_chunks"],
  ["aorc__input", "aorc_zarr_chunks"],
];

function initLayerToggles() {
  for (const [checkboxId, layerId] of LAYER_TOGGLES) {
    const checkbox = document.getElementById(checkboxId);
    checkbox.addEventListener("change", () => {
      map.setFilter(layerId, checkbox.checked ? null : HIDDEN_FILTER);
    });
  }
}

// Keep each toggle switch's sliding handle text in sync with its checked state.
function initToggleSwitches() {
  document.querySelectorAll(".toggle-switch").forEach((toggleSwitch) => {
    const input = toggleSwitch.querySelector(".toggle-input");
    const handle = toggleSwitch.querySelector(".toggle-handle");
    const leftText = toggleSwitch.querySelector(".toggle-text-left").textContent;
    const rightText = toggleSwitch.querySelector(".toggle-text-right").textContent;

    const updateHandle = () => {
      handle.textContent = input.checked ? rightText : leftText;
    };
    updateHandle();
    // Delay so the text changes mid-slide.
    input.addEventListener("change", () => setTimeout(updateHandle, 180));
  });
}

// The map settings panel collapses to just its gear icon. Start collapsed on
// small screens (where map space is scarce) and open on large ones.
function initMapLegend() {
  const legend = document.getElementById("map-legend");
  const toggle = document.getElementById("map-legend-toggle");

  if (window.matchMedia("(max-width: 768px)").matches) {
    legend.classList.add("collapsed");
  }

  const syncAria = () =>
    toggle.setAttribute("aria-expanded", String(!legend.classList.contains("collapsed")));
  syncAria();

  toggle.addEventListener("click", () => {
    legend.classList.toggle("collapsed");
    syncAria();
  });
}

// The sidebar can be dragged wider/narrower by #sidebar-resizer and hidden
// with the burger button. Both are remembered across reloads.
const SIDEBAR_WIDTH_KEY = "ngiab-sidebar-width";
const SIDEBAR_HIDDEN_KEY = "ngiab-sidebar-hidden";
const SIDEBAR_MIN_WIDTH = 280;
// Always leave at least this much of the window for the map.
const SIDEBAR_MIN_MAP_WIDTH = 240;

function initSidebar() {
  const layout = document.getElementById("app-layout");
  const sidebar = document.getElementById("sidebar");
  const resizer = document.getElementById("sidebar-resizer");
  const showButton = document.getElementById("sidebar-toggle");
  const hideButton = document.getElementById("sidebar-collapse");

  const clampWidth = (width) =>
    Math.round(
      Math.max(SIDEBAR_MIN_WIDTH, Math.min(width, window.innerWidth - SIDEBAR_MIN_MAP_WIDTH))
    );

  const setWidth = (width) => {
    layout.style.setProperty("--sidebar-width", `${clampWidth(width)}px`);
    map?.resize();
  };

  const saved = Number(localStorage.getItem(SIDEBAR_WIDTH_KEY));
  if (saved) setWidth(saved);

  // The burger in the sidebar title hides it; the floating one over the map,
  // only shown while it's hidden, brings it back.
  const setHidden = (hidden) => {
    layout.classList.toggle("sidebar-hidden", hidden);
    localStorage.setItem(SIDEBAR_HIDDEN_KEY, hidden ? "1" : "");
    map?.resize();
  };
  setHidden(localStorage.getItem(SIDEBAR_HIDDEN_KEY) === "1");
  // On narrow screens the sidebar sits below the map and the page scrolls, so
  // go back to the top when hiding it and scroll down to it when showing it.
  const isStacked = () => window.matchMedia("(max-width: 768px)").matches;
  hideButton.addEventListener("click", () => {
    setHidden(true);
    if (isStacked()) window.scrollTo(0, 0);
    showButton.focus({ preventScroll: true });
  });
  showButton.addEventListener("click", () => {
    setHidden(false);
    hideButton.focus({ preventScroll: true });
    if (isStacked()) sidebar.scrollIntoView({ behavior: "smooth", block: "start" });
  });

  resizer.addEventListener("pointerdown", (e) => {
    if (e.button !== 0) return;
    e.preventDefault();
    resizer.setPointerCapture(e.pointerId);
    layout.classList.add("resizing");
    const left = sidebar.getBoundingClientRect().left;
    const onMove = (ev) => setWidth(ev.clientX - left);
    const onUp = () => {
      resizer.removeEventListener("pointermove", onMove);
      layout.classList.remove("resizing");
      localStorage.setItem(SIDEBAR_WIDTH_KEY, String(sidebar.offsetWidth));
    };
    resizer.addEventListener("pointermove", onMove);
    resizer.addEventListener("pointerup", onUp, { once: true });
    resizer.addEventListener("pointercancel", onUp, { once: true });
  });

  // Keyboard resizing for the focused handle.
  resizer.addEventListener("keydown", (e) => {
    if (e.key !== "ArrowLeft" && e.key !== "ArrowRight") return;
    e.preventDefault();
    const step = e.shiftKey ? 64 : 16;
    setWidth(sidebar.offsetWidth + (e.key === "ArrowRight" ? step : -step));
    localStorage.setItem(SIDEBAR_WIDTH_KEY, String(sidebar.offsetWidth));
  });

  resizer.addEventListener("dblclick", () => {
    layout.style.removeProperty("--sidebar-width");
    localStorage.removeItem(SIDEBAR_WIDTH_KEY);
    map?.resize();
  });

  // Keep a saved width from crowding out the map when the window shrinks.
  window.addEventListener("resize", () => {
    if (layout.style.getPropertyValue("--sidebar-width")) setWidth(sidebar.offsetWidth);
  });
}

function initWorkflowForm() {
  const on = (id, event, handler) =>
    document.getElementById(id).addEventListener(event, handler);

  on("runcmd-toggle", "change", () => {
    updateCliPrefix();
    updateCliCommand();
  });

  on("start-time", "change", updateCliCommand);
  on("end-time", "change", updateCliCommand);

  on("workflow-input", "input", updateCliCommand);
  on("workflow-input", "change", () => {
    const domain = getDomain();
    if (domain?.type === "gage") zoomToGage(domain.site);
  });
  initDomainSearch(document.getElementById("workflow-input"));

  // Recompute the upstream highlight when the subset type changes.
  on("radio-nexus", "change", updateUpstreamHighlight);
  on("radio-catchment", "change", updateUpstreamHighlight);
  on("radio-nexus", "change", updateCliCommand);
  on("radio-catchment", "change", updateCliCommand);

  on("zoom-selection", "click", zoomToSelection);
  on("copy-to-clip", "click", copyCliCommand);
}

document.addEventListener("DOMContentLoaded", () => {
  initMap();
  initSidebar();
  initWorkflowForm();
  initModelPanel();
  initLayerToggles();
  initToggleSwitches();
  initMapLegend();
  updateCliPrefix();
  updateCliCommand();
});
