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
const reportMilestones = {
    submitted: "Kronos saved your request in the queue.",
    started: "A worker started the report task.",
    succeeded: "The worker finished the task.",
    retried: "The task hit an error. Kronos will try again.",
    requeued_by_watchdog: "The worker stopped responding. Kronos put the task back in the queue.",
    failed: "The report task stopped without finishing.",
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
    job.textContent = `Job #${recording.job_id} · Worker A → Worker B`;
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

function showJob(job, events) {
    $("job-details").hidden = false;
    $("job-id").textContent = `#${job.id}`;
    $("worker-id").textContent = job.worker_id || "Awaiting worker";
    $("attempt").textContent = job.attempts || "Waiting to start";
    const story = $("live-story");
    story.replaceChildren(...events.flatMap(({ event_type }) => {
        const description = reportMilestones[event_type];
        if (!description) return [];
        const step = document.createElement("li");
        step.textContent = description;
        return [step];
    }));
    story.hidden = story.children.length === 0;
    showReport($("live-report"), job.result);
    $("live-details").hidden = false;
    showTimeline($("live-events"), events);
    const descriptions = {
        pending: "Waiting for a worker.",
        claimed: "A worker picked up the task.",
        running: "Report task running.",
        retrying: "Waiting to try again.",
        succeeded: job.result ? "Sales report ready." : "Report task complete.",
        failed: "Report task failed.",
    };
    const status = $("live-status");
    const description = descriptions[job.status] || job.status;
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
    status.textContent = run.id ? "Reconnecting to your job…" : "Connecting to the demo server…";
    while (Date.now() < deadline) {
        try {
            if (!run.id) {
                await json(`${apiBase}/health`);
                status.textContent = "Sending your report request…";
                const job = await json(`${apiBase}/demo/jobs`, {
                    method: "POST",
                    headers: { "Content-Type": "application/json" },
                    body: JSON.stringify({ request_id: run.key }),
                });
                run.id = job.id;
            }
            // Read status first. Its transition and event commit together.
            const job = await json(`${apiBase}/jobs/${run.id}`);
            const events = await json(`${apiBase}/jobs/${run.id}/timeline`);
            showJob(job, events);
            if (terminal.has(job.status)) {
                start.disabled = false;
                start.textContent = "Run another job";
                return;
            }
            failures = 0;
            await delay(700);
        } catch (error) {
            if (error.status === 404 && run.id) {
                status.textContent = "The server no longer has this job.";
                start.disabled = false;
                return;
            }
            failures += 1;
            status.textContent = error.status === 429
                ? "The demo is busy. Waiting to send your request…"
                : run.id ? "Connection interrupted. Reconnecting to your job…"
                    : "Waiting for the demo server to start. Trying again…";
            await delay(Math.min(4000, 800 * failures));
        }
    }
    status.textContent = run.id ? "Live updates paused. Reconnect to keep following this job."
        : "The demo server is taking longer than expected. Retry to send the same request.";
    retry.hidden = false;
}

$("run-job").addEventListener("click", () => {
    $("job-details").hidden = true;
    $("live-story").hidden = true;
    $("live-report").hidden = true;
    $("live-details").hidden = true;
    $("live-events").replaceChildren();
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
json("sample-orders.json").then((orders) => {
    $("order-rows").replaceChildren(...orders.map(
        (order) => tableRow(`#${order.id}`, order.region, usd.format(order.amount_cents / 100))
    ));
    $("orders-summary").textContent = `View the ${orders.length} sample orders`;
    $("sample-orders").hidden = false;
}).catch(() => { /* The displayed result still comes from the job response. */ });
json("benchmark-results.json").then(({ workload, results }) => {
    $("benchmark-context").textContent = `${workload.jobs} ${workload.job_type} jobs per run · ${workload.clients} client threads · ${workload.worker_threads} threads per worker`;
    bars("benchmark-chart", results.map((run) => [`${run.workers} worker${run.workers === 1 ? "" : "s"}`, run.successful_jobs_per_second]), " jobs/s");
}).catch(() => {
    $("benchmark-context").textContent = "Benchmark results are unavailable.";
});
