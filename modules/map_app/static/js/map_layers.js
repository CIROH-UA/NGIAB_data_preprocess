// Hydrofabric sources and layers merged into the incoming basemap style.
// Loaded before main.js; exposes updateIncomingStyle and HIDDEN_FILTER globals.

// Legacy filter that matches nothing: an empty "any" is always false.
const HIDDEN_FILTER = ["any"];

// Flowpaths paint shared with the datastream viewer
// (https://github.com/JoshCu/datastream_viewer, src/map/flowpathstyle.js):
// widths follow stream order when zoomed out and the channel's true width
// (widthcm) when zoomed in.
const BASE_FLOWPATH_PAINT = {
  "line-color": "rgb(0, 119, 187)",
  "line-width": [
    "interpolate", ["exponential", 2], ["zoom"],
    // low zoom: purely cartographic, by order
    4, ["interpolate", ["exponential", 1.6], ["get", "order"], 1, 0.3, 8, 3],
    8, ["max",
         ["interpolate", ["exponential", 1.6], ["get", "order"], 1, 0.6, 8, 5],
         ["*", ["coalesce", ["get", "widthcm"], 0], 0.0000327]],
    12, ["max",
         ["interpolate", ["exponential", 1.6], ["get", "order"], 1, 1, 8, 7],
         ["*", ["coalesce", ["get", "widthcm"], 0], 0.000523]],
    // high zoom: true ground width, with a 1px floor
    16, ["max", 1, ["*", ["coalesce", ["get", "widthcm"], 0], 0.00837]],
    22, ["max", 1, ["*", ["coalesce", ["get", "widthcm"], 0], 0.536]],
  ],
  // Fade orders in progressively instead of popping
  "line-opacity": [
    "interpolate", ["linear"], ["zoom"],
    1.3, 0,
    3,   ["step", ["get", "order"], 0, 6, 1],   // order 6+
    5,   ["step", ["get", "order"], 0, 4, 1],   // order 4+
    6,   ["step", ["get", "order"], 0, 3, 1],   // order 3+
    7,   ["step", ["get", "order"], 0, 2, 1],   // order 2+
    8,   1,                                      // order 1
  ],
};

function updateIncomingStyle(previousStyle, nextStyle) {
  const s3_url = "https://communityhydrofabric.s3.us-east-1.amazonaws.com/map/";
  const upstream_index_url = s3_url + "only_geometry/upstream_index/";

  const hydrofabric_map_data = {
    sources: {
      "flowpaths": {
        type: "vector",
        url: "pmtiles://" + upstream_index_url + "flowpaths.pmtiles",
      },
      "divides": {
        type: "vector",
        url: "pmtiles://" + upstream_index_url + "divides.pmtiles",
      },
      // Gage points: hl_uri is "gages-<site>", id is the flowpath it sits on.
      "gages": {
        type: "vector",
        url: "pmtiles://" + s3_url + "pmtiles/gages.pmtiles",
      },
      "camels_basins": {
        type: "vector",
        url: "pmtiles://" + s3_url + "camels.pmtiles",
      },
      "nwm_zarr_chunks": {
        type: "vector",
        url: "pmtiles://" + s3_url + "forcing_chunks/nwm_retro_v3_zarr_chunks.pmtiles",
      },
      "aorc_zarr_chunks": {
        type: "vector",
        url: "pmtiles://" + s3_url + "forcing_chunks/aorc_zarr_chunks.pmtiles",
      },
    },
    layers: [
      {
        id: "flowpaths",
        type: "line",
        source: "flowpaths",
        "source-layer": "flowpaths",
        layout: {
          "line-cap": "round",
          "line-join": "round",
          // draw big rivers on top of small tributaries
          "line-sort-key": ["get", "order"],
        },
        paint: { ...BASE_FLOWPATH_PAINT },
      },
      {
        // Invisible fat overlay of the flowpaths, so hovering thin lines is
        // forgiving. Mouse events for the results tooltip bind to this layer.
        id: "flowpaths-hover",
        type: "line",
        source: "flowpaths",
        "source-layer": "flowpaths",
        layout: {
          "line-cap": "round",
        },
        paint: {
          "line-width": 14,
          "line-color": "#000000",
          "line-opacity": 0,
        },
      },
      {
        id: "divides",
        type: "fill",
        source: "divides",
        "source-layer": "divides",
        paint: {
          "fill-color": "rgba(0, 0, 0, 0)",
          "fill-outline-color": [
            "interpolate",
            ["linear"],
            ["zoom"],
            6,
            "rgba(1, 1, 1, 0)",
            7,
            "rgba(1, 1, 1, 0.5)",
          ],
        },
      },
      {
        id: "selected-divides",
        type: "fill",
        source: "divides",
        "source-layer": "divides",
        paint: {
          "fill-color": "rgba(238, 51, 119, 0.316)",
          "fill-outline-color": "rgba(238, 51, 119, 0.7)",
        },
        filter: HIDDEN_FILTER,
      },
      {
        id: "upstream-divides",
        type: "fill",
        source: "divides",
        "source-layer": "divides",
        paint: {
          "fill-color": "rgba(238, 119, 51, 0.278)",
          "fill-outline-color": "rgba(238, 119, 51, 0.7)",
        },
        filter: HIDDEN_FILTER,
      },
      {
        id: "camels",
        type: "line",
        source: "camels_basins",
        "source-layer": "camels_basins",
        filter: HIDDEN_FILTER,
        paint: {
          "line-width": 1.5,
          "line-color": "rgba(134, 30, 232, 1)",
        },
      },
      {
        id: "nwm_zarr_chunks",
        type: "line",
        source: "nwm_zarr_chunks",
        "source-layer": "nwm_zarr_chunks",
        filter: HIDDEN_FILTER,
        paint: {
          "line-width": 1,
          "line-color": "#555555",
        },
      },
      {
        id: "aorc_zarr_chunks",
        type: "line",
        source: "aorc_zarr_chunks",
        "source-layer": "aorc_zarr_chunks",
        filter: HIDDEN_FILTER,
        paint: {
          "line-width": 1,
          "line-color": "#ff8800",
        },
      },
      {
        id: "conus_gages",
        type: "circle",
        source: "gages",
        "source-layer": "gages",
        filter: HIDDEN_FILTER,
        paint: {
          "circle-radius": {
            stops: [[3, 2], [11, 5]],
          },
          "circle-color": "#1a1a2e",
          "circle-stroke-color": "#ffffff",
          "circle-stroke-width": 1,
          "circle-opacity": {
            stops: [[3, 0], [9, 1]],
          },
          "circle-stroke-opacity": {
            stops: [[3, 0], [9, 1]],
          },
        },
      },
    ]
  };
  const boostTextHalo = (layer) => ({ ...layer, paint: { ...layer.paint, "text-halo-width": 3, "text-halo-blur": 3 }, });

  return {
    ...nextStyle,
    sources: {
      ...nextStyle.sources,
      ...hydrofabric_map_data.sources,
    },
    layers: [
      // base layers, then our layers, then symbol layers (icons stripped, halos boosted)
      ...nextStyle.layers.filter((layer) => layer.type !== "symbol"),
      ...hydrofabric_map_data.layers,
      ...nextStyle.layers
        .filter((layer) => layer.type === "symbol" && !layer.paint?.["text-halo-width"] && !layer.layout?.["icon-image"]),
      ...nextStyle.layers
        .filter((layer) => layer.type === "symbol" && layer.paint?.["text-halo-width"])
        .map(boostTextHalo),
    ],
  };
}
