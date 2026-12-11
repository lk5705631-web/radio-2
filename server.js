const express = require("express");
const http = require("http");
const { Server } = require("socket.io");
const cors = require("cors");

const app = express();
app.use(cors());
app.use(express.json());

const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: "*", methods: ["GET", "POST"] }
});

const APPS_SCRIPT_URL = process.env.APPS_SCRIPT_URL || "";

async function callAppsScript(payload) {
  if (!APPS_SCRIPT_URL) {
    throw new Error("חסר משתנה סביבה APPS_SCRIPT_URL בשרת");
  }
  const res = await fetch(APPS_SCRIPT_URL, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload)
  });
  return res.json();
}

const BASE_MAX_PRODUCERS = 2;
const BASE_MAX_BROADCASTER = 3;

let tempExtraProducers = 0;
let tempExtraBroadcasters = 0;
let tempProducerTimer = null;
let tempBroadcasterTimer = null;

let isBroadcastStopped = false;
let nowPlayingTrack = "";
let schedulesList = [];

const connectedStaff = new Map();
const waitingCallers = [];
const callLines = {
  1: { id: 1, status: "free", callerSocketId: null, callerName: "", callerTopic: "", mutedForBroadcaster: false },
  2: { id: 2, status: "free", callerSocketId: null, callerName: "", callerTopic: "", mutedForBroadcaster: false },
  3: { id: 3, status: "free", callerSocketId: null, callerName: "", callerTopic: "", mutedForBroadcaster: false },
  4: { id: 4, status: "free", callerSocketId: null, callerName: "", callerTopic: "", mutedForBroadcaster: false }
};

function getLiveCounts() {
  let liveProducers = 0;
  let liveBroadcasters = 0;
  for (const u of connectedStaff.values()) {
    if (u.mode === "LIVE") {
      if (u.role === "producer") liveProducers++;
      if (u.role === "broadcaster") liveBroadcasters++;
    }
  }
  return { liveProducers, liveBroadcasters };
}

function getEffectiveLimits() {
  return {
    maxProducers: BASE_MAX_PRODUCERS + tempExtraProducers,
    maxBroadcasters: BASE_MAX_BROADCASTER + tempExtraBroadcasters
  };
}

function buildPublicState() {
  const counts = getLiveCounts();
  const limits = getEffectiveLimits();
  return {
    isBroadcastStopped,
    nowPlayingTrack,
    schedules: schedulesList,
    liveProducers: counts.liveProducers,
    liveBroadcasters: counts.liveBroadcasters,
    maxProducers: limits.maxProducers,
    maxBroadcasters: limits.maxBroadcasters,
    users: Array.from(connectedStaff.values()).map((u) => ({
      socketId: u.socketId,
      username: u.username,
      role: u.role,
      mode: u.mode,
      canControlByProducer: u.canControlByProducer
    })),
    waitingCallers: waitingCallers.map((c) => ({
      socketId: c.socketId,
      name: c.name,
      topic: c.topic
    })),
    lines: callLines
  };
}

function broadcastSystemState() {
  io.emit("system_state", buildPublicState());
}

async function refreshSchedulesFromScript() {
  try {
    if (!APPS_SCRIPT_URL) return;
    const data = await callAppsScript({ action: "list_schedules" });
    if (data && data.success && Array.isArray(data.schedules)) {
      schedulesList = data.schedules;
    }
  } catch (_) {}
}

app.get("/", (req, res) => {
  res.send("Radio Shimon Live Server is Running");
});

app.get("/api/status", (req, res) => {
  res.json(buildPublicState());
});

app.post("/api/login", async (req, res) => {
  try {
    const { username, password } = req.body;
    const data = await callAppsScript({ action: "login", username, password });
    if (data && data.success && Array.isArray(data.schedules)) {
      schedulesList = data.schedules;
    }
    res.json(data);
  } catch (err) {
    res.status(500).json({ success: false, error: err.message });
  }
});

app.post("/api/users/list", async (req, res) => {
  try {
    const { requester } = req.body;
    const data = await callAppsScript({ action: "list_users", requester });
    if (data && data.success && Array.isArray(data.schedules)) {
      schedulesList = data.schedules;
      broadcastSystemState();
    }
    res.json(data);
  } catch (err) {
    res.status(500).json({ success: false, error: err.message });
  }
});

app.post("/api/users/create", async (req, res) => {
  try {
    const { requester, newUsername, newPassword, newRole } = req.body;
    const data = await callAppsScript({
      action: "create_user",
      requester,
      newUsername,
      newPassword,
      newRole
    });
    res.json(data);
  } catch (err) {
    res.status(500).json({ success: false, error: err.message });
  }
});

app.post("/api/users/permission", async (req, res) => {
  try {
    const { requester, targetUser, allowCreate } = req.body;
    const data = await callAppsScript({
      action: "set_permission",
      requester,
      targetUser,
      allowCreate
    });
    res.json(data);
  } catch (err) {
    res.status(500).json({ success: false, error: err.message });
  }
});

app.post("/api/schedules/list", async (req, res) => {
  try {
    await refreshSchedulesFromScript();
    res.json({ success: true, schedules: schedulesList });
  } catch (err) {
    res.status(500).json({ success: false, error: err.message });
  }
});

app.post("/api/schedules/add", async (req, res) => {
  try {
    const data = await callAppsScript({
      action: "add_schedule_slot",
      ...req.body
    });
    if (data && data.success && Array.isArray(data.schedules)) {
      schedulesList = data.schedules;
      io.emit("schedules_updated", { schedules: schedulesList });
      broadcastSystemState();
    }
    res.json(data);
  } catch (err) {
    res.status(500).json({ success: false, error: err.message });
  }
});

app.post("/api/schedules/delete", async (req, res) => {
  try {
    const { requester, slotId } = req.body;
    const data = await callAppsScript({
      action: "delete_schedule_slot",
      requester,
      slotId
    });
    if (data && data.success && Array.isArray(data.schedules)) {
      schedulesList = data.schedules;
      io.emit("schedules_updated", { schedules: schedulesList });
      broadcastSystemState();
    }
    res.json(data);
  } catch (err) {
    res.status(500).json({ success: false, error: err.message });
  }
});

app.post(["/api/folders/tree", "/api/tree"], async (req, res) => {
  try {
    const { username } = req.body;
    const data = await callAppsScript({ action: "get_tree", username });
    res.json(data);
  } catch (err) {
    res.status(500).json({ success: false, error: err.message });
  }
});

app.post(["/api/folders/subfolder", "/api/subfolder"], async (req, res) => {
  try {
    const { parentFolderId, folderName } = req.body;
    const data = await callAppsScript({
      action: "create_subfolder",
      parentFolderId,
      folderName
    });
    res.json(data);
  } catch (err) {
    res.status(500).json({ success: false, error: err.message });
  }
});

app.post("/api/quotas/temp", (req, res) => {
  const { roleType, extraCount, durationMinutes } = req.body;
  const extra = Math.max(0, Number(extraCount) || 0);
  const mins = Math.max(1, Number(durationMinutes) || 10);

  if (roleType === "producer") {
    tempExtraProducers = extra;
    if (tempProducerTimer) clearTimeout(tempProducerTimer);
    tempProducerTimer = setTimeout(() => {
      tempExtraProducers = 0;
      broadcastSystemState();
    }, mins * 60 * 1000);
  } else if (roleType === "broadcaster") {
    tempExtraBroadcasters = extra;
    if (tempBroadcasterTimer) clearTimeout(tempBroadcasterTimer);
    tempBroadcasterTimer = setTimeout(() => {
      tempExtraBroadcasters = 0;
      broadcastSystemState();
    }, mins * 60 * 1000);
  } else {
    return res.status(400).json({ success: false, error: "סוג תפקיד לא תקין" });
  }

  broadcastSystemState();
  res.json({ success: true, limits: getEffectiveLimits() });
});

io.on("connection", (socket) => {
  socket.emit("system_state", buildPublicState());

  socket.on("staff_join", async ({ username, role, desiredMode }) => {
    const counts = getLiveCounts();
    const limits = getEffectiveLimits();
    let finalMode = desiredMode === "LIVE" ? "LIVE" : "NOT_BROADCASTING";

    if (finalMode === "LIVE") {
      if (role === "producer" && counts.liveProducers >= limits.maxProducers) {
        finalMode = "NOT_BROADCASTING";
      }
      if (role === "broadcaster" && counts.liveBroadcasters >= limits.maxBroadcasters) {
        finalMode = "NOT_BROADCASTING";
      }
    }

    if (!schedulesList.length) {
      await refreshSchedulesFromScript();
    }

    connectedStaff.set(socket.id, {
      socketId: socket.id,
      username,
      role,
      mode: finalMode,
      canControlByProducer: false
    });

    socket.emit("staff_mode_updated", {
      mode: finalMode,
      reason: finalMode !== desiredMode ? "המכסה מלאה כרגע – הועברת למצב לא משדר" : ""
    });

    broadcastSystemState();
  });

  socket.on("set_broadcast_mode", ({ targetMode }) => {
    const user = connectedStaff.get(socket.id);
    if (!user) return;

    if (targetMode === "NOT_BROADCASTING") {
      user.mode = "NOT_BROADCASTING";
      socket.emit("staff_mode_updated", { mode: "NOT_BROADCASTING", reason: "" });
      broadcastSystemState();
      return;
    }

    const counts = getLiveCounts();
    const limits = getEffectiveLimits();

    if (user.role === "producer" && user.mode !== "LIVE" && counts.liveProducers >= limits.maxProducers) {
      socket.emit("staff_mode_updated", { mode: "NOT_BROADCASTING", reason: "מכסת המפיקים המשדרים מלאה" });
      return;
    }
    if (user.role === "broadcaster" && user.mode !== "LIVE" && counts.liveBroadcasters >= limits.maxBroadcasters) {
      socket.emit("staff_mode_updated", { mode: "NOT_BROADCASTING", reason: "מכסת השדרנים המשדרים מלאה" });
      return;
    }

    user.mode = "LIVE";
    socket.emit("staff_mode_updated", { mode: "LIVE", reason: "" });
    broadcastSystemState();
  });

  socket.on("broadcaster_live_ready", () => {
    io.emit("broadcaster_stream_available", { broadcasterSocketId: socket.id });
    broadcastSystemState();
  });

  socket.on("broadcaster_now_playing", ({ trackName }) => {
    nowPlayingTrack = String(trackName || "").trim();
    io.emit("now_playing_track", { trackName: nowPlayingTrack });
    broadcastSystemState();
  });

  socket.on("toggle_broadcast_stop", ({ stop }) => {
    const user = connectedStaff.get(socket.id);
    if (!user) return;
    if (!["main_admin", "admin", "producer"].includes(user.role)) return;

    isBroadcastStopped = Boolean(stop);
    broadcastSystemState();
  });

  socket.on("update_screen_state", ({ allowProducerControl }) => {
    const user = connectedStaff.get(socket.id);
    if (!user) return;
    if (typeof allowProducerControl === "boolean") {
      user.canControlByProducer = allowProducerControl;
    }
    broadcastSystemState();
  });

  socket.on("producer_remote_action", ({ broadcasterSocketId, actionPayload }) => {
    const producer = connectedStaff.get(socket.id);
    const target = connectedStaff.get(broadcasterSocketId);
    if (!producer || producer.role !== "producer" || !target) return;

    if (!target.canControlByProducer) {
      socket.emit("remote_control_denied", { message: "השדרן לא הפעיל אישור שליטה למפיק" });
      return;
    }

    io.to(broadcasterSocketId).emit("apply_remote_action", {
      byProducer: producer.username,
      actionPayload
    });
  });

  socket.on("listener_chat_message", ({ senderName, text }) => {
    if (!text || !String(text).trim()) return;
    io.emit("chat_message", {
      sender: String(senderName || "מאזין").slice(0, 40),
      text: String(text).slice(0, 400),
      time: new Date().toLocaleTimeString("he-IL", { hour: "2-digit", minute: "2-digit" })
    });
  });

  socket.on("listener_request_call", ({ name, topic }) => {
    const exists = waitingCallers.find((c) => c.socketId === socket.id);
    if (!exists) {
      waitingCallers.push({
        socketId: socket.id,
        name: String(name || "מאזין").slice(0, 40),
        topic: String(topic || "כללי").slice(0, 80)
      });
      broadcastSystemState();
    }
  });

  socket.on("producer_answer_line", ({ lineId, callerSocketId }) => {
    const staff = connectedStaff.get(socket.id);
    if (!staff || !["producer", "admin", "main_admin"].includes(staff.role)) return;
    const line = callLines[lineId];
    if (!line || line.status !== "free") return;

    const idx = waitingCallers.findIndex((c) => c.socketId === callerSocketId);
    if (idx === -1) return;
    const [caller] = waitingCallers.splice(idx, 1);

    line.status = "screening_producer";
    line.callerSocketId = caller.socketId;
    line.callerName = caller.name;
    line.callerTopic = caller.topic;
    line.mutedForBroadcaster = true;

    io.to(caller.socketId).emit("call_connected_to_producer", { lineId });
    broadcastSystemState();
  });

  socket.on("producer_transfer_to_broadcaster", ({ lineId }) => {
    const staff = connectedStaff.get(socket.id);
    if (!staff || !["producer", "admin", "main_admin"].includes(staff.role)) return;
    const line = callLines[lineId];
    if (!line || line.status !== "screening_producer") return;

    line.status = "with_broadcaster";
    line.mutedForBroadcaster = false;

    if (line.callerSocketId) {
      io.to(line.callerSocketId).emit("call_transferred_to_broadcaster", { lineId });
    }
    broadcastSystemState();
  });

  socket.on("set_line_broadcaster_mute", ({ lineId, muted }) => {
    const line = callLines[lineId];
    if (!line || line.status === "free") return;
    line.mutedForBroadcaster = Boolean(muted);
    broadcastSystemState();
  });

  socket.on("hangup_line", ({ lineId }) => {
    const line = callLines[lineId];
    if (!line) return;
    if (line.callerSocketId) {
      io.to(line.callerSocketId).emit("call_ended", { lineId });
    }
    line.status = "free";
    line.callerSocketId = null;
    line.callerName = "";
    line.callerTopic = "";
    line.mutedForBroadcaster = false;
    broadcastSystemState();
  });

  socket.on("webrtc_signal", ({ toSocketId, data, context }) => {
    if (!toSocketId) return;
    io.to(toSocketId).emit("webrtc_signal", {
      fromSocketId: socket.id,
      data,
      context
    });
  });

  socket.on("disconnect", () => {
    connectedStaff.delete(socket.id);
    const wIdx = waitingCallers.findIndex((c) => c.socketId === socket.id);
    if (wIdx !== -1) waitingCallers.splice(wIdx, 1);

    for (const id of [1, 2, 3, 4]) {
      if (callLines[id].callerSocketId === socket.id) {
        callLines[id].status = "free";
        callLines[id].callerSocketId = null;
        callLines[id].callerName = "";
        callLines[id].callerTopic = "";
        callLines[id].mutedForBroadcaster = false;
      }
    }
    broadcastSystemState();
  });
});

refreshSchedulesFromScript();

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`Radio Shimon server running on port ${PORT}`);
});
