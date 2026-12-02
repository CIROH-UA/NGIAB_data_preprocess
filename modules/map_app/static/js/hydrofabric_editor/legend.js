// A map legend for the active editor tool, as a MapLibre control. Tools list
// their entries in `legend`: { swatch, color, label }, where swatch is one of
//   dot         a filled circle (a point feature)
//   ring        a hollow circle
//   line        a solid line (a highlighted flowpath)
//   dashed      a dashed line
//   connection  a dashed line with an arrow (where something drains)
//   arrow       a flow-direction chevron

const SVG = "http://www.w3.org/2000/svg";

function svgEl(tag, attrs) {
  const node = document.createElementNS(SVG, tag);
  for (const [k, v] of Object.entries(attrs)) node.setAttribute(k, v);
  return node;
}

const chevron = (color, x = 11) => [
  svgEl("path", { d: `M${x - 3} 3 L${x + 3} 7 L${x - 3} 11`, fill: "none", stroke: "#fff", "stroke-width": 4, "stroke-linecap": "round", "stroke-linejoin": "round" }),
  svgEl("path", { d: `M${x - 3} 3 L${x + 3} 7 L${x - 3} 11`, fill: "none", stroke: color, "stroke-width": 2, "stroke-linecap": "round", "stroke-linejoin": "round" }),
];

const SWATCHES = {
  dot: (c) => [svgEl("circle", { cx: 11, cy: 7, r: 5, fill: c, stroke: "#fff", "stroke-width": 1.5 })],
  ring: (c) => [svgEl("circle", { cx: 11, cy: 7, r: 4.5, fill: "none", stroke: c, "stroke-width": 2 })],
  line: (c) => [svgEl("line", { x1: 2, y1: 7, x2: 20, y2: 7, stroke: c, "stroke-width": 4, "stroke-linecap": "round", "stroke-opacity": 0.85 })],
  dashed: (c) => [svgEl("line", { x1: 2, y1: 7, x2: 20, y2: 7, stroke: c, "stroke-width": 2.5, "stroke-dasharray": "3 3" })],
  connection: (c) => [
    svgEl("line", { x1: 1, y1: 7, x2: 21, y2: 7, stroke: c, "stroke-width": 2.5, "stroke-dasharray": "3 3" }),
    ...chevron(c),
  ],
  arrow: (c) => chevron(c),
};

function swatch({ swatch: kind, color }) {
  const svg = svgEl("svg", { width: 22, height: 14, viewBox: "0 0 22 14", "aria-hidden": "true" });
  svg.append(...(SWATCHES[kind] ?? SWATCHES.dot)(color));
  return svg;
}

export class LegendControl {
  #el = null;
  #list = null;
  #title = null;

  onAdd() {
    this.#el = document.createElement("div");
    this.#el.className = "maplibregl-ctrl hfe-legend";
    const toggle = document.createElement("button");
    toggle.type = "button";
    toggle.className = "hfe-legend-toggle";
    toggle.setAttribute("aria-expanded", "true");
    this.#title = document.createElement("span");
    toggle.append(this.#title);
    toggle.addEventListener("click", () => {
      const collapsed = this.#el.classList.toggle("collapsed");
      toggle.setAttribute("aria-expanded", String(!collapsed));
    });
    this.#list = document.createElement("ul");
    this.#list.className = "hfe-legend-list";
    this.#el.append(toggle, this.#list);
    return this.#el;
  }

  onRemove() {
    this.#el?.remove();
    this.#el = null;
  }

  // Show `entries` under `title`; hidden when there are none.
  show(title, entries = []) {
    if (!this.#el) return;
    this.#title.textContent = title;
    this.#list.replaceChildren(
      ...entries.map((entry) => {
        const li = document.createElement("li");
        const label = document.createElement("span");
        label.textContent = entry.label;
        li.append(swatch(entry), label);
        return li;
      })
    );
    this.#el.hidden = !entries.length;
  }
}
