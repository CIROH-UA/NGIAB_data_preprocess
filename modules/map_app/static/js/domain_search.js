// Autocomplete for the Domain input (#workflow-input): USGS streamflow gages
// by name or site number, and catchments by cat-N / wb-N / a short number.
// A trimmed port of the datastream viewer's map search
// (https://github.com/JoshCu/datastream_viewer, src/map/search.js and
// src/data/usgscatalog.js), without its river groups.
//
// The gage list is every USGS site with a continuous discharge record, from
// the USGS Water Data API. It's fetched the first time the input is focused
// (~5 MB, a few seconds) and cached in localStorage for CATALOG_TTL_MS.
//
// Classic script, loaded after main.js; uses its setWorkflowInput,
// zoomToGage and zoomToCatchment. Exposes initDomainSearch.

const DomainSearch = (() => {
  const USGS_API = "https://api.waterdata.usgs.gov/ogcapi/v1";
  const CACHE_KEY = "ngiab-usgs-flow-gages-v2";
  const CATALOG_TTL_MS = 7 * 24 * 60 * 60 * 1000;
  // A gage that reported within this long of the fetch is "active".
  const ACTIVE_WINDOW_MS = 30 * 24 * 60 * 60 * 1000;
  // monitoring_location_id ranges fetched in parallel (pages are
  // cursor-chained, so one big query is much slower). Ids outside the cuts
  // still land in the first or last range.
  const SLICE_CUTS = ["USGS-0228", "USGS-0534", "USGS-0815", "USGS-1424", "USGS-3851"];
  const MAX_SITES = 12;
  const SUGGEST_DELAY_MS = 120;

  // FIPS state code -> postal abbreviation.
  const STATE_ABBR = {
    "01": "AL", "02": "AK", "04": "AZ", "05": "AR", "06": "CA", "08": "CO", "09": "CT",
    "10": "DE", "11": "DC", "12": "FL", "13": "GA", "15": "HI", "16": "ID", "17": "IL",
    "18": "IN", "19": "IA", "20": "KS", "21": "KY", "22": "LA", "23": "ME", "24": "MD",
    "25": "MA", "26": "MI", "27": "MN", "28": "MS", "29": "MO", "30": "MT", "31": "NE",
    "32": "NV", "33": "NH", "34": "NJ", "35": "NM", "36": "NY", "37": "NC", "38": "ND",
    "39": "OH", "40": "OK", "41": "OR", "42": "PA", "44": "RI", "45": "SC", "46": "SD",
    "47": "TN", "48": "TX", "49": "UT", "50": "VT", "51": "VA", "53": "WA", "54": "WV",
    "55": "WI", "56": "WY", "60": "AS", "66": "GU", "69": "MP", "72": "PR", "78": "VI",
  };

  // USGS station-name abbreviations, expanded so "TOMBIGBEE R" and "Tombigbee
  // River" read the same.
  const ABBREV = {
    R: "RIVER", RV: "RIVER", RIV: "RIVER",
    CR: "CREEK", CK: "CREEK", CRK: "CREEK", C: "CREEK",
    BR: "BRANCH", BRN: "BRANCH", BK: "BROOK",
    NB: "NORTH BRANCH", SB: "SOUTH BRANCH", EB: "EAST BRANCH", WB: "WEST BRANCH", MB: "MIDDLE BRANCH",
    FK: "FORK", TR: "TRIBUTARY", TRIB: "TRIBUTARY",
    LK: "LAKE", RES: "RESERVOIR", RESV: "RESERVOIR",
    BYU: "BAYOU", CNL: "CANAL", SL: "SLOUGH", SLO: "SLOUGH",
    DIV: "DIVERSION", DR: "DRAIN", BRK: "BROOK",
    N: "NORTH", S: "SOUTH", E: "EAST", W: "WEST",
    NO: "NORTH", SO: "SOUTH", M: "MIDDLE", MID: "MIDDLE",
    NF: "NORTH FORK", SF: "SOUTH FORK", EF: "EAST FORK", WF: "WEST FORK", MF: "MIDDLE FORK",
    L: "LITTLE", LTL: "LITTLE", LIT: "LITTLE",
    ST: "SAINT", STE: "SAINTE", FT: "FORT", MT: "MOUNT", MTN: "MOUNTAIN",
    SPG: "SPRING", SPGS: "SPRINGS", HBR: "HARBOR", PT: "POINT",
  };

  // ---- Catalog: fetch, cache, install ---------------------------------------

  let catalog = null; // { fetchedAt, sites: [{ no, name, state, lon, lat, area, active, words, compactName }] }
  let loading = null;

  async function fetchSlice(lo, hi) {
    const clauses = ["data_type = 'Continuous values'", "parameter_code = '00060'"];
    if (lo) clauses.push(`monitoring_location_id >= '${lo}'`);
    if (hi) clauses.push(`monitoring_location_id < '${hi}'`);
    let url = `${USGS_API}/collections/combined-metadata/items?${new URLSearchParams({
      f: "json",
      limit: "50000",
      properties: [
        "monitoring_location_id",
        "monitoring_location_name",
        "state_code",
        "county_name",
        "drainage_area",
        "contributing_drainage_area",
        "altitude",
        "vertical_datum",
        "hydrologic_unit_code",
        "begin",
        "end",
      ].join(","),
      "filter-lang": "cql-text",
      filter: clauses.join(" AND "),
    })}`;
    const features = [];
    for (let page = 0; url && page < 10; page++) {
      const res = await fetch(url);
      if (!res.ok) throw new Error(`USGS API ${res.status}`);
      const json = await res.json();
      features.push(...(json.features || []));
      url = (json.links || []).find((l) => l.rel === "next")?.href;
    }
    return features;
  }

  // Compact rows, one per site:
  //   [no, name, state, lon, lat, area, endMs, beginMs, county, contribArea, altitude, datum, huc]
  // Areas are mi², altitude ft.
  async function fetchCatalog() {
    const bounds = [null, ...SLICE_CUTS, null];
    const slices = await Promise.all(
      bounds.slice(0, -1).map((lo, i) => fetchSlice(lo, bounds[i + 1]))
    );
    const sites = new Map();
    for (const f of slices.flat()) {
      const p = f.properties;
      const xy = f.geometry?.coordinates;
      if (!p.monitoring_location_id?.startsWith("USGS-") || !xy) continue;
      const no = p.monitoring_location_id.slice(5);
      const end = Date.parse(p.end) || 0;
      const begin = Date.parse(p.begin) || 0;
      const site = sites.get(no);
      if (site) {
        // several discharge series at one site: span them all
        site[6] = Math.max(site[6], end);
        if (begin && (!site[7] || begin < site[7])) site[7] = begin;
        continue;
      }
      sites.set(no, [
        no,
        p.monitoring_location_name || no,
        STATE_ABBR[p.state_code] || "",
        Math.round(xy[0] * 1e5) / 1e5,
        Math.round(xy[1] * 1e5) / 1e5,
        typeof p.drainage_area === "number" ? p.drainage_area : null,
        end,
        begin,
        p.county_name || "",
        typeof p.contributing_drainage_area === "number" ? p.contributing_drainage_area : null,
        typeof p.altitude === "number" ? p.altitude : null,
        p.vertical_datum || "",
        p.hydrologic_unit_code || "",
      ]);
    }
    return { fetchedAt: Date.now(), rows: [...sites.values()] };
  }

  function install(raw) {
    const activeSince = raw.fetchedAt - ACTIVE_WINDOW_MS;
    catalog = {
      fetchedAt: raw.fetchedAt,
      sites: raw.rows.map(
        ([no, name, state, lon, lat, area, end, begin, county, contribArea, altitude, datum, huc]) => {
          const words = nameWords(name);
          return {
            no, name, state, lon, lat, area, end, begin, county, contribArea, altitude, datum, huc,
            active: end >= activeSince,
            words,
            compactName: words.join(""),
          };
        }
      ),
    };
    catalog.byNo = new Map(catalog.sites.map((site) => [site.no, site]));
  }

  function readCache() {
    try {
      return JSON.parse(localStorage.getItem(CACHE_KEY));
    } catch {
      return null;
    }
  }

  // The cached list straight away if there is one; a fresh fetch when there
  // isn't or it's stale (a failed refresh keeps the stale copy).
  function loadCatalog() {
    if (loading) return loading;
    loading = (async () => {
      if (!catalog) {
        const cached = readCache();
        if (cached?.rows) install(cached);
      }
      if (catalog && Date.now() - catalog.fetchedAt < CATALOG_TTL_MS) return catalog;
      try {
        const raw = await fetchCatalog();
        install(raw);
        try {
          localStorage.setItem(CACHE_KEY, JSON.stringify(raw));
        } catch (err) {
          console.warn("Couldn't cache the USGS gage list:", err);
        }
      } catch (err) {
        console.error("USGS gage list load failed:", err);
      }
      return catalog;
    })().finally(() => {
      loading = null;
    });
    return loading;
  }

  // ---- Matching --------------------------------------------------------------

  // Uppercase words with abbreviations expanded: "Tombigbee R. nr Coffeeville"
  // -> ["TOMBIGBEE", "RIVER", "NR", "COFFEEVILLE"].
  function nameWords(text) {
    const words = String(text || "")
      .toUpperCase()
      .replace(/@/g, " AT ")
      .split(/[^A-Z0-9]+/)
      .filter(Boolean);
    return words.flatMap((w) => (ABBREV[w] ? ABBREV[w].split(" ") : [w]));
  }

  // Share of the query's trigrams found in `text`: catches typos.
  function trigramScore(q, text) {
    if (q.length < 4) return 0;
    let hits = 0;
    const n = q.length - 2;
    for (let i = 0; i < n; i++) if (text.includes(q.slice(i, i + 3))) hits++;
    return hits / n;
  }

  // How well the query matches a name (0 = not at all). Spaces are ignored
  // for the main test, so "TOM BIGBEE" finds "TOMBIGBEE RIVER".
  function matchScore(qWords, qCompact, words, compactName) {
    const at = compactName.indexOf(qCompact);
    if (at === 0) return 4;
    if (at > 0) return 3;
    if (qWords.every((q) => words.some((w) => w.startsWith(q)))) {
      return words[0].startsWith(qWords[0]) ? 2.5 : 2;
    }
    const tri = trigramScore(qCompact, compactName);
    return tri >= 0.7 ? tri : 0;
  }

  // Tie-break: reporting gages, then bigger basins.
  function rankSite(a, b) {
    return b.active - a.active || (b.area ?? 0) - (a.area ?? 0);
  }

  // Gages matching free text, best first. Digits match site numbers by prefix.
  function searchSites(text) {
    if (!catalog) return [];
    const idQuery = /^\s*(?:(?:usgs|gages?)[-_ ]?)?(\d{3,15})\s*$/i.exec(text);
    if (idQuery) {
      return catalog.sites
        .filter((s) => s.no.startsWith(idQuery[1]))
        .sort((a, b) => a.no.length - b.no.length || rankSite(a, b))
        .slice(0, MAX_SITES);
    }
    const qWords = nameWords(text);
    const qCompact = qWords.join("");
    if (qCompact.length < 2) return [];
    const hits = [];
    for (const s of catalog.sites) {
      const score = matchScore(qWords, qCompact, s.words, s.compactName);
      if (score) hits.push({ s, score });
    }
    hits.sort((a, b) => b.score - a.score || rankSite(a.s, b.s));
    return hits.slice(0, MAX_SITES).map((x) => x.s);
  }

  // What an entry asks for directly:
  //   "cat-123", "wb-123", "123"        -> { catchment: 123 }
  //   "USGS-01013500", "01013500"       -> { site: "01013500" }
  // USGS site numbers are 8–15 digits and catchment ids stay under 8.
  function parseEntry(text) {
    const gage = /^\s*(?:(?:usgs|gages?)[-_ ]?)?(\d{8,15})\s*$/i.exec(text);
    if (gage) return { site: gage[1] };
    const cat = /^\s*(?:(?:cat|wb)[-_ ]?)?(\d+)\s*$/i.exec(text);
    return cat ? { catchment: Number(cat[1]) } : null;
  }

  // Dropdown rows: { kind: "catchment", num } | { kind: "site", site }
  //   | { kind: "gage", no } (a site number the list lacks) | { kind: "note", text }
  function suggestionsFor(text) {
    const out = [];
    const parsed = parseEntry(text);
    if (parsed?.catchment != null) out.push({ kind: "catchment", num: parsed.catchment });
    if (/^\s*(cat|wb)/i.test(text)) return out;

    if (!catalog) {
      if (parsed?.site) out.push({ kind: "gage", no: parsed.site });
      out.push({ kind: "note", text: "Loading the USGS gage list…" });
      return out;
    }
    const sites = searchSites(text);
    for (const site of sites) out.push({ kind: "site", site });
    if (parsed?.site && !sites.some((s) => s.no === parsed.site)) {
      out.push({ kind: "gage", no: parsed.site });
    }
    if (!out.length) out.push({ kind: "note", text: "No matches" });
    return out;
  }

  // ---- Dropdown ----------------------------------------------------------------

  function optionRow(item) {
    const row = document.createElement("div");
    row.className = `domain-search-option ${item.kind}`;
    row.setAttribute("role", "option");
    const main = document.createElement("span");
    main.className = "domain-search-main";
    const sub = document.createElement("span");
    sub.className = "domain-search-sub";

    if (item.kind === "site") {
      const { site } = item;
      row.classList.toggle("inactive", !site.active);
      main.textContent = site.name;
      sub.textContent = site.no;
      row.title = `USGS-${site.no}${site.active ? "" : " (not reporting)"}`;
    } else if (item.kind === "catchment") {
      main.textContent = `Catchment cat-${item.num}`;
    } else if (item.kind === "gage") {
      main.textContent = `Gage ${item.no}`;
      sub.textContent = "USGS";
    } else {
      row.classList.add("disabled");
      main.textContent = item.text;
    }
    row.append(main, sub);
    return row;
  }

  function init(input) {
    const wrapper = document.createElement("div");
    wrapper.className = "domain-search";
    input.closest(".join").before(wrapper);
    wrapper.append(input.closest(".join"));

    const list = document.createElement("div");
    list.className = "domain-search-list";
    list.setAttribute("role", "listbox");
    const status = document.createElement("div");
    status.className = "domain-search-status";
    status.hidden = true;
    wrapper.append(list, status);

    input.setAttribute("role", "combobox");
    input.setAttribute("aria-autocomplete", "list");
    input.autocomplete = "off";
    input.spellcheck = false;

    let items = [];
    let active = -1;
    let timer = null;

    const setStatus = (text, isError = false) => {
      status.textContent = text;
      status.classList.toggle("error", isError);
      status.hidden = !text;
    };

    const render = (next) => {
      items = next;
      list.replaceChildren(...items.map(optionRow));
      list.style.display = items.length ? "block" : "none";
      active = -1;
    };

    const setActive = (i, scroll = true) => {
      list.children[active]?.classList.remove("active");
      active = i;
      const row = list.children[i];
      if (!row) return;
      row.classList.add("active");
      if (scroll) row.scrollIntoView({ block: "nearest" });
    };

    const suggest = () => {
      const text = input.value;
      if (!text.trim() || document.activeElement !== input) return render([]);
      render(suggestionsFor(text));
      if (!catalog) {
        loadCatalog().then(() => {
          if (input.value === text && document.activeElement === input) suggest();
        });
      }
    };

    const choose = async (item) => {
      if (!item || item.kind === "note") return;
      render([]);
      setStatus("");
      if (item.kind === "catchment") {
        const catId = `cat-${item.num}`;
        setWorkflowInput("basin", catId);
        try {
          if (!(await zoomToCatchment(catId))) setStatus(`${catId} isn't in the hydrofabric`, true);
        } catch (err) {
          setStatus(`Catchment lookup failed: ${err.message}`, true);
        }
        return;
      }
      const no = item.site?.no ?? item.no;
      setWorkflowInput("gage", no);
      const fallback = item.site ? [item.site.lon, item.site.lat] : undefined;
      if (!(await zoomToGage(fallback))) {
        setStatus(`Gage ${no} isn't in the hydrofabric, so it can't be subset`, true);
      }
    };

    input.addEventListener("focus", () => {
      loadCatalog();
      if (input.value && !items.length) suggest();
    });
    input.addEventListener("input", () => {
      setStatus("");
      clearTimeout(timer);
      timer = setTimeout(suggest, SUGGEST_DELAY_MS);
    });
    input.addEventListener("blur", () => render([]));
    input.addEventListener("keydown", (e) => {
      if (e.key === "Escape") {
        render([]);
      } else if (e.key === "Enter") {
        e.preventDefault();
        clearTimeout(timer);
        const current = items.length ? items : suggestionsFor(input.value);
        const item = current[active] ?? current.find((x) => x.kind !== "note");
        if (item) choose(item);
        else render([]);
      } else if (e.key === "ArrowDown" || e.key === "ArrowUp") {
        e.preventDefault();
        if (!items.length) return suggest();
        const step = e.key === "ArrowDown" ? 1 : -1;
        let i = active;
        for (let n = 0; n < items.length; n++) {
          i = (i + step + items.length) % items.length;
          if (items[i].kind !== "note") break;
        }
        setActive(i);
      }
    });
    // Rows act on mousedown, before the input's blur closes the list.
    list.addEventListener("mousedown", (e) => {
      const row = e.target.closest(".domain-search-option");
      if (!row) return;
      e.preventDefault();
      choose(items[[...list.children].indexOf(row)]);
    });
    list.addEventListener("mousemove", (e) => {
      const row = e.target.closest(".domain-search-option");
      const i = row ? [...list.children].indexOf(row) : -1;
      if (i >= 0 && i !== active) setActive(i, false);
    });
  }

  // Catalog entry for a USGS site number, or null (not loaded / not listed).
  // Hydrofabric gage ids can be 8+ digits with or without a leading zero.
  function siteInfo(no) {
    if (!catalog) return null;
    const digits = String(no).replace(/\D/g, "");
    return catalog.byNo.get(digits) ?? catalog.byNo.get(digits.padStart(8, "0")) ?? null;
  }

  return { init, loadCatalog, siteInfo };
})();

function initDomainSearch(input) {
  DomainSearch.init(input);
}
