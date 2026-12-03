/* Starts the real StaySync app with disposable data and a predictable model response. */
const fs = require("node:fs");
const path = require("node:path");
const { once } = require("node:events");
const { setTimeout: delay } = require("node:timers/promises");
const { createRequire } = require("node:module");

const [root, readyFile] = process.argv.slice(2);
const fromStaySync = createRequire(path.join(root, "backend", "package.json"));
const mongoose = fromStaySync("mongoose");
const Stay = fromStaySync("./src/models/Stay");
const Room = fromStaySync("./src/models/Room");
const User = fromStaySync("./src/models/User");
const Complaint = fromStaySync("./src/models/Complaint");
const { issueUserToken } = fromStaySync("./src/utils/generateToken");

const fetchLive = globalThis.fetch;
globalThis.fetch = async (url, options) => {
  if (url !== "https://api.openai.com/v1/responses") return fetchLive(url, options);
  const request = JSON.parse(options.body);
  const evidence = request.input.find(item => item.type === "function_call_output");
  await delay(650, undefined, { signal: options.signal });
  if (!evidence) {
    return Response.json({ status: "completed", output: [{
      type: "function_call", name: "find_related_open_complaints", arguments: "{}", call_id: "related",
    }] });
  }
  const { complaints } = JSON.parse(evidence.output);
  const recommendation = {
    priority: "high", reason: "The property has related plumbing reports.",
    nextAction: "Ask maintenance to inspect the leak.", draftReply: "We have received your complaint.",
    evidenceIds: complaints.slice(0, 1).map(complaint => complaint.id),
  };
  return Response.json({ status: "completed", output: [{
    type: "message", role: "assistant", content: [{ type: "output_text", text: JSON.stringify(recommendation) }],
  }] });
};

async function start() {
  await mongoose.connect(process.env.TEST_MONGO_URI, { serverSelectionTimeoutMS: 5000 });
  const app = fromStaySync("./src/app");
  const scenarios = [];
  for (let pg = 1; pg <= 5; pg++) {
    const property = "PG " + pg;
    const stay = await Stay.create({ name: property, code: "PG" + pg });
    const stayId = stay._id;
    const room = await Room.create({ stayId, roomNumber: "204", capacity: 2, rentAmount: 100 });
    const tenant = await User.create({
      stayId, role: "tenant", username: "Fixture resident",
      email: "resident@example.test", password: "fixture-only", roomId: room._id,
    });
    const complaints = await Complaint.create([1, 2].map(number => ({
      stayId, tenantId: tenant._id, roomId: room._id, category: "Plumbing",
      description: property + " Room 204 tap leaking, report " + number,
    })));
    for (const [index, complaint] of complaints.entries()) {
      const username = "Admin " + (index + 1);
      const admin = await User.create({
        stayId, role: "admin", username, email: "admin" + index + "@example.test", password: "fixture-only",
      });
      scenarios.push({
        property, admin: username, token: issueUserToken(admin), stay_id: String(stayId),
        complaint_id: String(complaint._id), evidence_id: String(complaints[1 - index]._id),
      });
    }
  }
  app.get("/__fixture/results-count", async (req, res) => {
    const count = await mongoose.connection.collection("complaint_triage_results").countDocuments();
    res.json({ count });
  });
  const server = app.listen(0, "127.0.0.1");
  await once(server, "listening");
  fs.writeFileSync(readyFile + ".new", JSON.stringify({ port: server.address().port, scenarios }), { mode: 0o600 });
  fs.renameSync(readyFile + ".new", readyFile);
  process.on("SIGTERM", () => server.close(() => mongoose.disconnect()));
}

start().catch(error => {
  console.error(error);
  process.exit(1);
});
