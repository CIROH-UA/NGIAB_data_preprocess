// Model panel: a preset select plus the chain it stands for, shown as chips in
// run order, which can be edited with an autocompleting input. Editing the
// chain switches the select to "Custom chain…" (or to a preset it matches).
//
// The chain is checked with /validate_models as it changes. Chips for models
// whose requirements aren't met (e.g. CFE without SLoTH) are highlighted, the
// missing models are offered as one-click "+ sloth" fixes and float to the top
// of the autocomplete. confirmModelWarnings() asks before a run, like the
// CLI's "Run anyway?" prompt.
//
// Classic script, loaded after main.js; uses its updateCliCommand and
// isRoutingEnabled. Exposes getSelectedModels, initModelPanel and
// confirmModelWarnings.

const ModelPicker = (() => {
  let chain = [];
  // name -> { description, routable }, from the page (MODEL_REGISTRY order).
  let info = {};
  // Unmet requirements of the current chain, from /validate_models:
  // [{ model (null for routing), any_of: [...], message, insert: "start"|"end" }]
  let requirements = [];
  let checkSeq = 0;
  let checkTimer = null;

  // Suggestion rows and the highlighted one.
  let options = [];
  let active = -1;

  const el = (id) => document.getElementById(id);

  function setChain(models, { fromPreset = false } = {}) {
    chain = models;
    if (!fromPreset) syncPresetSelect();
    render();
    updateCliCommand();
    clearTimeout(checkTimer);
    checkTimer = setTimeout(check, 200);
  }

  function addModel(name, where = "end") {
    if (!(name in info) || chain.includes(name)) return;
    setChain(where === "start" ? [name, ...chain] : [...chain, name]);
  }

  function removeAt(index) {
    setChain(chain.filter((_, i) => i !== index));
  }

  // Show the preset the chain matches, or Custom.
  function syncPresetSelect() {
    const select = el("model-select");
    const value = chain.join(" ");
    const match = [...select.options].find((o) => o.value !== "custom" && o.value === value);
    select.value = match ? match.value : "custom";
  }

  // Requirement messages for each model in the chain that has unmet ones.
  function unmetByModel() {
    const unmet = new Map();
    for (const req of requirements) {
      if (!req.model) continue;
      unmet.set(req.model, [...(unmet.get(req.model) ?? []), req.message]);
    }
    return unmet;
  }

  // Models that would fix an unmet requirement -> a short reason, e.g. "needed by cfe".
  function neededModels() {
    const needed = new Map();
    for (const req of requirements) {
      for (const name of req.any_of) {
        if (chain.includes(name) || needed.has(name)) continue;
        needed.set(name, { reason: req.model ? `needed by ${req.model}` : "for routing", req });
      }
    }
    return needed;
  }

  // ---- Chips -----------------------------------------------------------------

  function render() {
    const box = el("model-chain");
    const input = el("model-custom");
    box.querySelectorAll(".model-chip, .model-arrow").forEach((node) => node.remove());
    const unmet = unmetByModel();

    chain.forEach((name, i) => {
      const chip = document.createElement("span");
      chip.className = "model-chip";
      const problems = unmet.get(name);
      chip.classList.toggle("needs", Boolean(problems));
      chip.title = [info[name]?.description, ...(problems ?? [])].filter(Boolean).join("\n");

      const label = document.createElement("span");
      label.textContent = name;
      const remove = document.createElement("button");
      remove.type = "button";
      remove.textContent = "×";
      remove.title = `Remove ${name}`;
      remove.setAttribute("aria-label", `Remove ${name}`);
      remove.addEventListener("click", (e) => {
        e.stopPropagation();
        removeAt(i);
      });
      chip.append(label, remove);
      if (i > 0) {
        const arrow = Object.assign(document.createElement("span"), {
          className: "model-arrow",
          textContent: "→",
        });
        arrow.setAttribute("aria-hidden", "true");
        box.insertBefore(arrow, input);
      }
      box.insertBefore(chip, input);
    });
    input.placeholder = chain.length ? "add model…" : "type a model, e.g. sloth";
  }

  // ---- Messages under the chain ------------------------------------------------

  function showMessages(warnings, error) {
    const box = el("model-messages");
    box.classList.toggle("error", Boolean(error));
    if (error) {
      box.replaceChildren(Object.assign(document.createElement("div"), { textContent: error }));
      box.hidden = false;
      return;
    }

    const rows = [];
    const covered = new Set();
    for (const req of requirements) {
      covered.add(req.message);
      const row = document.createElement("div");
      row.append(Object.assign(document.createElement("div"), { textContent: req.message }));
      const fixable = req.any_of.filter((name) => !chain.includes(name));
      if (fixable.length) {
        const fixes = document.createElement("div");
        fixes.className = "model-message-fixes";
        for (const name of fixable) {
          const button = document.createElement("button");
          button.type = "button";
          button.className = "model-fix";
          button.textContent = `+ ${name}`;
          button.title = `Add ${name} to the ${req.insert} of the chain`;
          button.addEventListener("click", () => addModel(name, req.insert));
          fixes.append(button);
        }
        row.append(fixes);
      }
      rows.push(row);
    }
    // Warnings that adding a model can't fix, e.g. a standalone model coupled
    // with physics models.
    for (const warning of warnings) {
      if (!covered.has(warning)) {
        rows.push(Object.assign(document.createElement("div"), { textContent: warning }));
      }
    }
    box.replaceChildren(...rows);
    box.hidden = !rows.length;
  }

  // Validate the current chain. Sequenced so a slow reply for an old chain
  // can't overwrite a newer one.
  async function check() {
    const seq = ++checkSeq;
    if (!chain.length) {
      requirements = [];
      render();
      showMessages([], "Add at least one model.");
      return;
    }
    let data = null;
    let error = null;
    try {
      const response = await fetch("/validate_models", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ models: chain, routing: isRoutingEnabled() }),
      });
      data = await response.json();
      if (!response.ok) error = data.error;
    } catch (err) {
      console.error("Model validation failed:", err);
      return;
    }
    if (seq !== checkSeq) return;
    requirements = error ? [] : data.requirements;
    render();
    showMessages(error ? [] : data.warnings, error);
    refreshSuggestions();
  }

  // ---- Autocomplete --------------------------------------------------------------

  // Models not yet in the chain matching the typed text, ones that fix an
  // unmet requirement first, then name-prefix matches.
  function suggestionsFor(text) {
    const query = text.trim().toLowerCase();
    const needed = neededModels();
    return Object.keys(info)
      .filter((name) => !chain.includes(name))
      .map((name, order) => {
        const desc = info[name].description.toLowerCase();
        const prefix = name.startsWith(query);
        const match = !query || prefix || name.includes(query) || desc.includes(query);
        return { name, order, prefix, match, need: needed.get(name) };
      })
      .filter((s) => s.match)
      .sort((a, b) => !!b.need - !!a.need || b.prefix - a.prefix || a.order - b.order);
  }

  function optionRow(option) {
    const row = document.createElement("div");
    row.className = "model-option";
    row.setAttribute("role", "option");
    const name = Object.assign(document.createElement("span"), {
      className: "model-option-name",
      textContent: option.name,
    });
    const desc = Object.assign(document.createElement("span"), {
      className: "model-option-desc",
      textContent: info[option.name].description,
    });
    row.append(name, desc);
    if (option.need) {
      row.append(
        Object.assign(document.createElement("span"), {
          className: "model-option-tag",
          textContent: option.need.reason,
        })
      );
    }
    return row;
  }

  function setActive(i) {
    const list = el("model-suggest");
    list.children[active]?.classList.remove("active");
    active = i;
    const row = list.children[i];
    if (!row) return;
    row.classList.add("active");
    row.scrollIntoView({ block: "nearest" });
  }

  function showSuggestions() {
    const input = el("model-custom");
    const list = el("model-suggest");
    options = suggestionsFor(input.value);
    list.replaceChildren(...options.map(optionRow));
    list.hidden = !options.length;
    input.setAttribute("aria-expanded", String(!list.hidden));
    active = -1;
    if (input.value.trim() && options.length) setActive(0);
  }

  function hideSuggestions() {
    el("model-suggest").hidden = true;
    el("model-custom").setAttribute("aria-expanded", "false");
    options = [];
    active = -1;
  }

  function refreshSuggestions() {
    if (document.activeElement === el("model-custom")) showSuggestions();
  }

  // Add a picked suggestion where its requirement says (SLoTH at the start),
  // otherwise at the end.
  function pick(option) {
    if (!option) return;
    el("model-custom").value = "";
    addModel(option.name, option.need?.req.insert ?? "end");
    showSuggestions();
  }

  // Typed or pasted "sloth nom cfe": add each complete, known name and leave
  // the rest in the input.
  function consumeTyped(input) {
    const parts = input.value.split(/[\s,]+/);
    const last = parts.pop();
    const leftover = [];
    for (const part of parts) {
      const name = part.toLowerCase();
      if (name in info && !chain.includes(name)) addModel(name);
      else if (part) leftover.push(part);
    }
    input.value = [...leftover, last].join(" ");
  }

  function init() {
    info = JSON.parse(el("model-info").textContent);
    const select = el("model-select");
    const input = el("model-custom");
    const list = el("model-suggest");

    select.addEventListener("change", () => {
      if (select.value === "custom") input.focus();
      else setChain(select.value.split(" "), { fromPreset: true });
    });
    el("routing-checkbox").addEventListener("change", () => setChain(chain));

    el("model-chain").addEventListener("click", () => input.focus());
    input.addEventListener("focus", showSuggestions);
    input.addEventListener("blur", hideSuggestions);
    input.addEventListener("input", () => {
      if (/[\s,]/.test(input.value)) consumeTyped(input);
      showSuggestions();
    });
    input.addEventListener("keydown", (e) => {
      if (e.key === "ArrowDown" || e.key === "ArrowUp") {
        e.preventDefault();
        if (list.hidden) return showSuggestions();
        if (!options.length) return;
        const step = e.key === "ArrowDown" ? 1 : -1;
        setActive((active + step + options.length) % options.length);
      } else if (e.key === "Enter") {
        e.preventDefault();
        pick(options[active]);
      } else if (e.key === "Tab" && input.value.trim() && options[active]) {
        e.preventDefault();
        pick(options[active]);
      } else if (e.key === "Escape") {
        hideSuggestions();
      } else if (e.key === "Backspace" && !input.value && chain.length) {
        removeAt(chain.length - 1);
      }
    });
    // Rows act on mousedown, before the input's blur closes the list.
    list.addEventListener("mousedown", (e) => {
      const row = e.target.closest(".model-option");
      if (!row) return;
      e.preventDefault();
      pick(options[[...list.children].indexOf(row)]);
    });

    setChain(select.value === "custom" ? [] : select.value.split(" "), { fromPreset: true });
  }

  function selected() {
    return [...chain];
  }

  // Before building or running: true to go ahead. Like the CLI, dependency
  // warnings ask "Run anyway?"; an invalid chain stops the run.
  async function confirmWarnings() {
    if (!chain.length) {
      alert("Add at least one model to the model chain.");
      return false;
    }
    let data;
    try {
      const response = await fetch("/validate_models", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ models: chain, routing: isRoutingEnabled() }),
      });
      data = await response.json();
      if (!response.ok) {
        alert(`Model configuration invalid: ${data.error}`);
        return false;
      }
    } catch (err) {
      return confirm(`Couldn't check the model chain (${err.message}). Run anyway?`);
    }
    if (!data.warnings.length) return true;
    const list = data.warnings.map((w) => `  • ${w}`).join("\n");
    return confirm(`Model configuration warnings:\n${list}\n\nRun anyway?`);
  }

  return { init, selected, confirmWarnings };
})();

// The models to couple, in run order (what the CLI's --models takes).
function getSelectedModels() {
  return ModelPicker.selected();
}

function initModelPanel() {
  ModelPicker.init();
}

function confirmModelWarnings() {
  return ModelPicker.confirmWarnings();
}
