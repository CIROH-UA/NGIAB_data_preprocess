// Use the shared workflow identifier field for manual basin-based steps.
function getSelectedIdentifier() {
    return document.getElementById("workflow-input").value.trim();
}

// The shared run output directory. When set, the forcings/configure/run steps
// act on this folder instead of deriving one from the selected basin id.
function getOutputDir() {
    return document.getElementById("output-dir").value.trim();
}

// The subset geopackage inside a run output directory, following the
// <dir>/config/<name>_subset.gpkg convention used by FilePaths.
function gpkgForOutputDir(dir) {
    const clean = dir.replace(/\/+$/, "");
    const name = clean.split("/").pop();
    return `${clean}/config/${name}_subset.gpkg`;
}

// Validation shared by the step buttons; each returns null after alerting.
// The domain is a catchment (cat-…) or, with the Gage box ticked, a gage id.
function requireDomain(action) {
    const inputFeature = getSelectedIdentifier();
    const isGage = document.getElementById("gage-checkbox").checked;
    if (isGage ? !/\d/.test(inputFeature) : !inputFeature.startsWith("cat-")) {
        alert(
            isGage
                ? `Please select or enter a gage ID, like 01646500, before ${action}.`
                : `Please select or enter a basin ID, like cat-2739307, or a gage, before ${action}.`
        );
        return null;
    }
    return { input_feature: inputFeature, input_type: isGage ? "gage" : "basin" };
}

function requireTimes() {
    const startTime = document.getElementById("start-time").value;
    const endTime = document.getElementById("end-time").value;
    if (!startTime || !endTime) {
        alert("Please select both start and end times.");
        return null;
    }
    if (new Date(startTime) >= new Date(endTime)) {
        alert("Start time must be before end time.");
        return null;
    }
    return { startTime, endTime };
}

// Return the existing subset geopackage path for a domain, or null.
async function existingSubsetPath(domain) {
    const response = await fetch("/subset_check", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(domain),
    });
    return response.status == 409 ? await response.text() : null;
}

function setStepOutput(html) {
    document.getElementById("step-output").innerHTML = html;
}

// For putting user-typed text (e.g. a custom model chain echoed back in an
// error) into setStepOutput's HTML.
function escapeHtml(text) {
    const el = document.createElement("span");
    el.textContent = text;
    return el.innerHTML;
}

// The tail of a failed CLI run's log, escaped and scrollable.
function cliLogHtml(text) {
    return `<pre class="cli-log">${escapeHtml(text)}</pre>`;
}

// Resolve the subset geopackage for the forcings/configure steps: from the
// output directory when one is set, otherwise from the selected domain.
// Alerts and returns null if neither yields a usable geopackage.
async function resolveGpkg(action) {
    const outputDir = getOutputDir();
    if (outputDir) {
        return gpkgForOutputDir(outputDir);
    }
    const domain = requireDomain(action);
    if (!domain) return null;
    const gpkg = await existingSubsetPath(domain);
    if (!gpkg) {
        alert("No existing geopackage found. Create a subset first.");
        return null;
    }
    return gpkg;
}

function setStepButtonsDisabled(disabled) {
    for (const id of ["subset-button", "forcings-button", "configure-button", "run-button"]) {
        document.getElementById(id).disabled = disabled;
    }
}

async function subset() {
    const domain = requireDomain("subsetting");
    if (!domain) return;

    const existing = await existingSubsetPath(domain);
    if (existing && !confirm("A geopackage already exists for that domain. Overwrite?")) {
        setStepOutput(`Subset canceled. Geopackage located at <code>${escapeHtml(existing)}</code>`);
        return;
    }

    const subsetType = getSubsetType();
    const started = performance.now();

    setStepButtonsDisabled(true);
    setStepOutput("Creating subset...");
    try {
        const response = await fetch("/subset", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ ...domain, subset_type: subsetType }),
        });
        const filename = await response.text();
        if (!response.ok) throw new Error(filename);
        const seconds = ((performance.now() - started) / 1000).toFixed(2);
        setStepOutput(`Done in ${seconds} s<br><code>${escapeHtml(filename)}</code>`);
    } catch (error) {
        setStepOutput(`Subset failed: ${escapeHtml(error.message)}`);
    } finally {
        setStepButtonsDisabled(false);
    }
}

function updateProgressBar(percent) {
    var bar = document.getElementById("bar");
    bar.style.width = percent + "%";
    var barText = document.getElementById("bar-text");
    barText.textContent = percent + "%";
}

// Update the forcings UI from one progress message ("NaN" while downloading,
// "ERROR: <msg>" on failure, otherwise a percentage). Calls done() when the
// run completes or fails.
function handleForcingsProgress(data, done) {
    if (data.startsWith("ERROR: ")) {
        done();
        forcingsFailed(data.slice("ERROR: ".length));
    } else if (data == "NaN") {
        setStepOutput("Downloading data...");
        document.getElementById('bar-text').textContent = "Downloading...";
        document.getElementById('bar').style.animation = "indeterminateAnimation 1s infinite linear";
    } else {
        const percent = parseInt(data, 10);
        updateProgressBar(percent);
        if (percent > 0 && percent < 100) {
            document.getElementById('bar').style.animation = "none"; // stop the indeterminate animation
            setStepOutput("Calculating zonal statistics. See progress below.");
        } else if (percent >= 100) {
            updateProgressBar(100); // Ensure the progress bar is full
            done();
            setStepOutput("Forcings generated successfully");
        }
    }
}

// Show a forcings failure and stop the progress animation.
function forcingsFailed(message) {
    const bar = document.getElementById('bar');
    bar.style.animation = "none";
    document.getElementById('bar-text').textContent = "Failed";
    setStepOutput(`Forcings failed:${cliLogHtml(message)}`);
}

// Progress is pushed over a websocket until the run completes or fails.
// Returns the socket so the caller can close it if the request fails.
function pollForcingsProgress(progressFile) {
    const protocol = location.protocol === 'https:' ? 'wss:' : 'ws:';
    const ws = new WebSocket(`${protocol}//${location.host}/ws/forcings_progress`);
    ws.onopen = () => ws.send(JSON.stringify(progressFile));
    ws.onmessage = (event) => handleForcingsProgress(event.data, () => ws.close());
    return ws;
}

async function forcings() {
    const times = requireTimes();
    if (!times) return;

    const gpkg = await resolveGpkg("generating forcings");
    if (!gpkg) return;

    const source = document.getElementById("datasource-toggle").checked ? "aorc" : "nwm";

    setStepButtonsDisabled(true);
    setStepOutput("Generating forcings...");
    document.getElementById("progress").classList.add("active");
    updateProgressBar(0);
    let progressSocket = null;
    try {
        const progressResponse = await fetch("/make_forcings_progress_file", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify(gpkg),
        });
        const progressFile = await progressResponse.text();
        if (!progressResponse.ok) throw new Error(progressFile);
        progressSocket = pollForcingsProgress(progressFile);

        const response = await fetch("/forcings", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({
                forcing_dir: gpkg,
                start_time: times.startTime,
                end_time: times.endTime,
                source: source,
            }),
        });
        if (!response.ok) {
            throw new Error((await response.text()) || `server returned ${response.status}`);
        }
    } catch (error) {
        progressSocket?.close();
        forcingsFailed(error.message);
    } finally {
        setStepButtonsDisabled(false);
    }
}

// Create the realization/model configuration for an existing subset.
async function configure() {
    const times = requireTimes();
    if (!times) return;

    const gpkg = await resolveGpkg("creating a realization");
    if (!gpkg) return;

    const models = getSelectedModels();
    setStepButtonsDisabled(true);
    setStepOutput("Creating realization...");
    try {
        const response = await fetch("/realization", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({
                forcing_dir: gpkg,
                start_time: times.startTime,
                end_time: times.endTime,
                models,
                routing: isRoutingEnabled(),
            }),
        });
        if (!response.ok) {
            const message = response.headers.get("Content-Type")?.includes("json")
                ? (await response.json()).error
                : `server returned ${response.status}`;
            throw new Error(message);
        }
        const data = await response.json();
        let output = `Realization created for ${escapeHtml(data.models.join(" → "))}`;
        if (!data.routing) output += " (t-route off)";
        if (data.warnings.length) output += `<br>Warnings: ${escapeHtml(data.warnings.join("; "))}`;
        setStepOutput(output);
    } catch (error) {
        setStepOutput(`Configure failed: ${escapeHtml(error.message)}`);
    } finally {
        setStepButtonsDisabled(false);
    }
}

// Run NGIAB against the already-preprocessed output folder. The CLI's --run
// flag validates the folder and runs any missing steps first.
async function runNgiab() {
    const times = requireTimes();
    if (!times) return;

    // Prefer the shared output directory, which is passed to the CLI as -o so
    // the run happens in that folder. The domain comes from its name when it
    // follows the cat-<id>/gage-<id> convention, otherwise from the selected
    // id (e.g. for vpu-01 or a custom --output_name folder).
    let inputFeature, inputType;
    const outputDir = getOutputDir();
    const name = outputDir.replace(/\/+$/, "").split("/").pop();
    if (/^gage-\d+$/.test(name)) {
        inputType = "gage";
        inputFeature = name.slice("gage-".length);
    } else if (/^cat-\d+$/.test(name)) {
        inputType = "basin";
        inputFeature = name;
    } else if (outputDir) {
        const domain = requireDomain(`running ${name}, whose folder name isn't cat-<id> or gage-<id>`);
        if (!domain) return;
        inputFeature = domain.input_feature;
        inputType = domain.input_type;
    } else {
        inputFeature = getSelectedIdentifier();
        if (!inputFeature) {
            alert("Please select or enter an ID first.");
            return;
        }
        inputType = document.getElementById("gage-checkbox").checked ? "gage" : "basin";
    }

    setStepButtonsDisabled(true);
    setStepOutput("Running NGIAB... this can take a while.");
    try {
        const response = await fetch("/run_cli", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({
                input_feature: inputFeature,
                input_type: inputType,
                output_dir: outputDir || undefined,
                start_time: times.startTime,
                end_time: times.endTime,
                // Used if --run has to build a missing realization first.
                models: getSelectedModels(),
                routing: isRoutingEnabled(),
                steps: ["run"],
            }),
        });
        const data = await response.json();
        if (!response.ok) throw new Error(data.error || "Run failed");
        setStepOutput(`NGIAB run complete<br><code>${escapeHtml(data.output_dir)}</code>`);

        // Show this run's t-route results on the map right away.
        document.getElementById("output-dir").value = data.output_dir;
        populateOutputDirOptions();
        loadResults();
    } catch (error) {
        setStepOutput(`Run failed:${cliLogHtml(error.message)}`);
    } finally {
        setStepButtonsDisabled(false);
    }
}

// Collect workflow options from the UI and run the complete CLI workflow.
async function runWorkflow() {
    const inputType = document.getElementById("gage-checkbox").checked ? "gage" : "basin";
    const inputFeature = getSelectedIdentifier();

    const runButton = document.getElementById("run-cli-button");
    const outputBox = document.getElementById("run-cli-output");

    if (!inputFeature) {
        alert(`Please enter a ${inputType} ID.`);
        return;
    }

    const times = requireTimes();
    if (!times) return;

    runButton.disabled = true;
    runButton.textContent = "Running...";

    const workflowStartTime = Date.now();

    // Show a running state while the backend processes the workflow.
    outputBox.innerHTML = `
        <div><strong>⏳ Workflow running...</strong></div>

        <div style="margin-top:8px;">
            This may take several minutes, especially when generating forcings or running NextGen.
        </div>

        <div style="margin-top:10px; color: var(--secondary-text);">
            <strong>Workflow steps:</strong><br>
            Subset hydrofabric → Generate forcings → Create realization → Run NextGen simulation
        </div>

        <div style="margin-top:12px;">
            Elapsed time: <span id="workflow-elapsed">0s</span>
        </div>
    `;

    // Keep an elapsed timer visible until the workflow request completes.
    const elapsedTimer = setInterval(() => {
        const elapsedSeconds = Math.floor((Date.now() - workflowStartTime) / 1000);
        const minutes = Math.floor(elapsedSeconds / 60);
        const seconds = elapsedSeconds % 60;

        const elapsedElement = document.getElementById("workflow-elapsed");
        if (elapsedElement) {
            elapsedElement.textContent =
                minutes > 0 ? `${minutes}m ${seconds}s` : `${seconds}s`;
        }
    }, 1000);

    // Send the selected input, forcing source, and model to Flask.
    fetch("/run_cli", {
        method: "POST",
        headers: {
            "Content-Type": "application/json"
        },
        body: JSON.stringify({
            input_feature: inputFeature,
            input_type: inputType,
            start_time: times.startTime,
            end_time: times.endTime,
            source: document.getElementById("datasource-toggle").checked ? "aorc" : "nwm",
            subset_type: getSubsetType(),
            models: getSelectedModels(),
            routing: isRoutingEnabled()
        })
    })
    .then(async response => {
        const data = await response.json();

        if (!response.ok) {
            throw new Error(data.error || "Failed to start workflow");
        }

        return data;
    })

    // Display the output folder and generated command after the workflow completes.
    .then(data => {
        const outputPath = data.output_dir;

        outputBox.innerHTML = `
            <div><strong>✅ Preprocessing and NextGen simulation completed successfully.</strong></div>

            <div style="margin-top:12px;">
                <strong>Output</strong><br>
                <code id="workflow-output-path">${escapeHtml(outputPath)}</code>
                <span
                    id="copy-output-path"
                    title="Copy output path"
                    style="cursor:pointer; margin-left:8px; user-select:none;">📋</span>
            </div>

            <details style="margin-top:12px;">
                <summary>Show Command</summary>
                <pre><code>${escapeHtml(data.command)}</code></pre>
            </details>
        `;

        // Bound here rather than inline so the path is never parsed as JS.
        const copyButton = document.getElementById("copy-output-path");
        copyButton.addEventListener("click", () => {
            navigator.clipboard.writeText(outputPath);
            copyButton.textContent = "✔";
            copyButton.title = "Copied!";
            setTimeout(() => {
                copyButton.textContent = "📋";
                copyButton.title = "Copy output path";
            }, 1200);
        });

        // Show this run's t-route results on the map right away.
        document.getElementById("output-dir").value = outputPath;
        populateOutputDirOptions();
        loadResults();
    })
    .catch(error => {
        outputBox.innerHTML = "❌ Workflow failed." + cliLogHtml(error.message);
    })
    .finally(() => {
        clearInterval(elapsedTimer);
        runButton.disabled = false;
        runButton.textContent = "Run Workflow";
    });
}

document.getElementById('subset-button').addEventListener('click', subset);
document.getElementById('forcings-button').addEventListener('click', forcings);
document.getElementById('configure-button').addEventListener('click', configure);
document.getElementById('run-button').addEventListener('click', runNgiab);
document.getElementById('run-cli-button').addEventListener('click', runWorkflow);