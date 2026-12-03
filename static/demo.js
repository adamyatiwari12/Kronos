const apiBase = (window.KRONOS_API_URL || "").replace(/\/$/, "");
const $ = (id) => document.getElementById(id);
const delay = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const terminal = new Set(["succeeded", "failed"]);
const usd = new Intl.NumberFormat("en-US", { style: "currency", currency: "USD" });
const labels = {
    submitted: "Submitted to queue", claimed: "Picked up by worker", started: "Started",
    succeeded: "Succeeded", failed: "Failed", retried: "Retry scheduled",
    retry_ready: "Ready to retry", requeued_by_watchdog: "Worker stopped. Job queued again.",
};
const stageStatus = {
    pending: "Waiting for a worker.",
    claimed: "A worker picked up this job.",
    retrying: "Waiting to try again.",
    succeeded: "Complete.",
    failed: "This job failed.",
};

async function json(url, options = {}) {
    const response = await fetch(url, { signal: AbortSignal.timeout(8000), ...options });
    if (!response.ok) {
        const error = new Error(`HTTP ${response.status}`);
        error.status = response.status;
        throw error;
    }
    return response.json();
}

function tableRow(...values) {
    const row = document.createElement("tr");
    for (const value of values) {
        const cell = document.createElement("td");
        cell.textContent = value;
        row.append(cell);
    }
    return row;
}

function showReport(container, result) {
    container.hidden = !result;
    if (!result) return;
    const report = $("sales-report").content.cloneNode(true);
    report.querySelector('[data-field="count"]').textContent = result.order_count;
    report.querySelector('[data-field="total"]').textContent = usd.format(result.total_revenue_cents / 100);
    const regions = Object.keys(result.revenue_by_region_cents).sort();
    report.querySelector('[data-field="regions"]').replaceChildren(...regions.map(
        (region) => tableRow(region, usd.format(result.revenue_by_region_cents[region] / 100))
    ));
    container.replaceChildren(report);
}

function showTimeline(list, events) {
    const start = Date.parse(events[0]?.timestamp);
    list.replaceChildren(...events.map((event) => {
        const row = document.createElement("li");
        const time = document.createElement("time");
        time.dateTime = event.timestamp;
        time.textContent = `+${((Date.parse(event.timestamp) - start) / 1000).toFixed(2)}s`;
        const detail = document.createElement("div");
        detail.textContent = labels[event.event_type] || event.event_type;
        const attribution = [event.worker_id, event.metadata?.attempt && `attempt ${event.metadata.attempt}`].filter(Boolean);
        if (attribution.length) {
            const worker = document.createElement("span");
            worker.textContent = attribution.join(" · ");
            detail.append(worker);
        }
        row.append(time, detail);
        return row;
    }));
}

async function loadRecording() {
    const recording = await json("recorded-run.json");
    const { events, result } = recording;
    const list = $("recorded-events");
    const replay = $("replay-recording");
    const report = $("recorded-report");
    const job = $("recorded-job");
    const milestones = Array.from($("recorded-summary").children, (step) => ({
        step,
        index: events.findIndex((event) => event.event_type === step.dataset.event),
    }));
    showTimeline(list, events);
    showReport(report, result);
    if (recording.validation) {
        const validation = $("recorded-validation");
        validation.textContent = `Validation job #${recording.validation.job_id} flagged ${recording.validation.rejected.length} rows before the report started.`;
        validation.hidden = false;
    }
    job.textContent = `Report job #${recording.job_id} · Worker A → Worker B`;
    job.hidden = false;
    $("recorded-details").hidden = false;
    replay.hidden = false;
    replay.addEventListener("click", async () => {
        replay.disabled = true;
        report.hidden = true;
        for (const { step, index } of milestones) {
            step.toggleAttribute("data-waiting", index >= 0);
        }
        list.replaceChildren();
        const start = Date.parse(events[0].timestamp);
        const clock = performance.now();
        for (const [index, event] of events.entries()) {
            const offset = Date.parse(event.timestamp) - start;
            await delay(Math.max(0, offset - (performance.now() - clock)));
            showTimeline(list, events.slice(0, index + 1));
            for (const milestone of milestones) {
                if (milestone.index === index) milestone.step.removeAttribute("data-waiting");
            }
            if (event.event_type === "succeeded" && result) report.hidden = false;
        }
        replay.disabled = false;
    });
}

function showStage(stage, job, description, state = job?.status) {
    const step = $(`${stage}-step`);
    if (state) step.dataset.status = state;
    else delete step.dataset.status;
    $(`${stage}-status`).textContent = description;
    const reference = $(`${stage}-ref`);
    reference.hidden = !job;
    if (job) {
        reference.textContent = [
            `Job #${job.id}`, job.worker_id, job.attempts && `Attempt ${job.attempts}`,
        ].filter(Boolean).join(" · ");
    }
}

function showWorkflow(validation, report, validationEvents, reportEvents) {
    const checked = validation.result;
    showStage("validation", validation, checked
        ? `${checked.orders.length} orders accepted · ${checked.rejected.length} rows flagged`
        : validation.status === "running" ? "Checking the CSV rows…" : stageStatus[validation.status]);

    const blocked = report.status === "pending" && validation.status !== "succeeded";
    const reportStatus = {
        ...stageStatus,
        running: "Calculating revenue by region…",
        succeeded: "Sales report ready.",
    };
    showStage("report", report,
        blocked ? "Waits for validation to succeed." : reportStatus[report.status],
        blocked && validation.status === "failed" ? "blocked" : report.status);

    $("row-issues").hidden = !checked?.rejected.length;
    if (checked) {
        $("issue-rows").replaceChildren(...checked.rejected.map((issue) => tableRow(issue.line, issue.reason)));
    }
    showReport($("live-report"), report.result);
    $("live-details").hidden = false;
    showTimeline($("validation-events"), validationEvents);
    showTimeline($("report-events"), reportEvents);

    const status = $("live-status");
    let description = "Validation and report jobs are queued.";
    if (validation.status === "failed") description = "Validation failed. The report stayed queued.";
    else if (report.status === "failed") description = "The report job failed.";
    else if (report.status === "succeeded") description = "Workflow complete.";
    else if (validation.status === "succeeded") description = "Validation complete. The report can now run.";
    if (status.textContent !== description) status.textContent = description;
}

let liveRun;
async function follow(run) {
    const start = $("run-job");
    const retry = $("retry-job");
    const status = $("live-status");
    start.disabled = true;
    retry.hidden = true;
    let failures = 0;
    const deadline = Date.now() + 90000;
    status.textContent = run.workflow ? "Reconnecting to your workflow…" : "Connecting to the demo server…";
    while (Date.now() < deadline) {
        try {
            if (!run.workflow) {
                await json(`${apiBase}/health`);
                status.textContent = "Sending your report request…";
                run.workflow = await json(`${apiBase}/demo/workflows`, {
                    method: "POST",
                    headers: { "Content-Type": "application/json" },
                    body: JSON.stringify({ request_id: run.key }),
                });
            }
            const { report_id, validation_id } = run.workflow;
            const reportUrl = `${apiBase}/jobs/${report_id}`;
            const validationUrl = `${apiBase}/jobs/${validation_id}`;
            // Read the dependent job first so an active report always follows completed validation.
            const report = await json(reportUrl);
            const validation = await json(validationUrl);
            const [validationEvents, reportEvents] = await Promise.all([
                json(`${validationUrl}/timeline`), json(`${reportUrl}/timeline`),
            ]);
            showWorkflow(validation, report, validationEvents, reportEvents);
            if (terminal.has(report.status) || validation.status === "failed") {
                start.disabled = false;
                start.textContent = "Run again";
                return;
            }
            failures = 0;
            await delay(700);
        } catch (error) {
            if (error.status === 404) {
                status.textContent = run.workflow ? "The server no longer has this workflow."
                    : "The demo server has yet to enable the live workflow.";
                start.disabled = false;
                return;
            }
            failures += 1;
            status.textContent = error.status === 429
                ? "The demo is busy. Waiting to send your request…"
                : run.workflow ? "Connection interrupted. Reconnecting to your workflow…"
                    : "Waiting for the demo server to start. Trying again…";
            await delay(Math.min(4000, 800 * failures));
        }
    }
    status.textContent = run.workflow ? "Live updates paused. Reconnect to keep following this workflow."
        : "The demo server is taking longer than expected. Retry to send the same request.";
    retry.hidden = false;
}

$("run-job").addEventListener("click", () => {
    showStage("validation", null, "Check order IDs, regions, and amounts.");
    showStage("report", null, "Waits for validation to finish.");
    $("row-issues").hidden = true;
    $("live-report").hidden = true;
    $("live-details").hidden = true;
    liveRun = { key: crypto.randomUUID() };
    follow(liveRun);
});
$("retry-job").addEventListener("click", () => follow(liveRun));

function bars(id, values, suffix = "") {
    const max = Math.max(1, ...values.map(([, value]) => value));
    $(id).replaceChildren(...values.map(([label, value]) => {
        const li = document.createElement("li");
        const name = document.createElement("span");
        name.textContent = label;
        const bar = document.createElement("progress");
        bar.max = max;
        bar.value = value;
        bar.setAttribute("aria-label", label);
        const count = document.createElement("span");
        count.textContent = `${value}${suffix}`;
        li.append(name, bar, count);
        return li;
    }));
}

let metricsGeneration = 0;
let metricsEnabled = false;
let metricsTimer;
let lastMetric;
const completionSamples = [];

function updateThroughput(succeeded) {
    const now = performance.now();
    if (lastMetric && succeeded >= lastMetric.succeeded) {
        completionSamples.push((succeeded - lastMetric.succeeded) * 1000 / (now - lastMetric.now));
        if (completionSamples.length > 12) completionSamples.shift();
        const max = Math.max(1, ...completionSamples);
        $("throughput").hidden = false;
        $("throughput-chart").replaceChildren(...completionSamples.map((sample) => {
            const bar = document.createElement("li");
            const label = `${sample.toFixed(2)} jobs/sec`;
            bar.style.setProperty("--height", `${Math.max(3, sample * 100 / max)}%`);
            bar.title = label;
            bar.setAttribute("aria-label", label);
            return bar;
        }));
    }
    lastMetric = { succeeded, now };
}

async function refreshMetrics(generation) {
    try {
        const data = await json(`${apiBase}/metrics`);
        if (generation !== metricsGeneration) return;
        $("metrics-status").textContent = `${data.active_workers} active workers · ${data.avg_latency_seconds.toFixed(2)}s mean completion time`;
        bars("status-chart", Object.entries(data.status_counts));
        updateThroughput(data.status_counts.succeeded || 0);
    } catch {
        if (generation !== metricsGeneration) return;
        $("metrics-status").textContent = "Connecting to live metrics. Retrying…";
    }
    metricsTimer = setTimeout(() => refreshMetrics(generation), 5000);
}

$("load-metrics").addEventListener("click", () => {
    metricsGeneration += 1;
    metricsEnabled = !metricsEnabled;
    $("load-metrics").textContent = metricsEnabled ? "Pause metrics" : "Load live metrics";
    if (metricsEnabled) {
        $("metrics-status").textContent = "Connecting to live metrics…";
        refreshMetrics(metricsGeneration);
    } else {
        clearTimeout(metricsTimer);
        lastMetric = undefined;
        completionSamples.length = 0;
        $("throughput").hidden = true;
        $("metrics-status").textContent = "Metrics paused.";
    }
});

if (!apiBase) {
    $("operator").hidden = false;
    $("load-dead-jobs").addEventListener("click", loadDeadJobs);
}

async function loadDeadJobs() {
    const status = $("dead-jobs-status");
    status.textContent = "Loading dead jobs…";
    try {
        const jobs = await json("/dead-jobs");
        $("dead-jobs").replaceChildren(...jobs.map((job) => {
            const row = document.createElement("li");
            const replay = document.createElement("button");
            row.textContent = `#${job.original_job_id} · ${job.type} · ${job.failure_reason} `;
            replay.textContent = "Replay";
            replay.className = "secondary";
            replay.addEventListener("click", async () => {
                replay.disabled = true;
                try {
                    await json(`/dead-jobs/${job.id}/replay`, { method: "POST" });
                    await loadDeadJobs();
                } catch {
                    status.textContent = "The replay request failed. Refresh the list before retrying.";
                    replay.disabled = false;
                }
            });
            row.append(replay);
            return row;
        }));
        status.textContent = jobs.length ? `${jobs.length} dead jobs` : "No dead jobs.";
    } catch {
        status.textContent = "Dead jobs are unavailable.";
    }
}

loadRecording().catch(() => { /* The static walkthrough remains visible. */ });
fetch("sales-import.csv", { signal: AbortSignal.timeout(8000) }).then(async (response) => {
    if (!response.ok) return;
    const preview = $("sample-csv");
    preview.textContent = await response.text();
    preview.hidden = false;
}).catch(() => { /* The sample remains available through its download link. */ });
json("benchmark-results.json").then(({ workload, results }) => {
    $("benchmark-context").textContent = `${workload.jobs} ${workload.job_type} jobs per run · ${workload.clients} client threads · ${workload.worker_threads} threads per worker`;
    bars("benchmark-chart", results.map((run) => [`${run.workers} worker${run.workers === 1 ? "" : "s"}`, run.successful_jobs_per_second]), " jobs/s");
}).catch(() => {
    $("benchmark-context").textContent = "Benchmark results are unavailable.";
});
