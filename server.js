// ==========================================
// שרת זמן-אמת לרדיו - שלב 2: Node.js + Socket.io + Render
// ==========================================

const express = require("express");
const http = require("http");
const cors = require("cors");
const { Server } = require("socket.io");

const app = express();
app.use(cors());
app.use(express.json());

const server = http.createServer(app);
const io = new Server(server, {
  cors: {
    origin: "*",
    methods: ["GET", "POST"]
  }
});

const PORT = process.env.PORT || 3000;
const GAS_URL =
  process.env.GAS_URL ||
  "https://script.google.com/macros/s/AKfycbyDhuVSftA_M4FlUQnRpS0SBBNAN52OtJo2m89dyL-e81-cCp00hPh0lZ5FUdcb6rLP/exec";

// מצב השידור בזיכרון (מגודר לשרת חינמי - נתונים קלים בלבד)
const state = {
  channel: "main",
  isBroadcastStopped: false,
  users: new Map(), // socketId -> { username, role, mode: 'LIVE' | 'NOT_BROADCASTING', canControlByProducer: false, screenState: {} }
  lines: {
    1: { id: 1, status: "free", callerName: null, callerSocketId: null, producerSocketId: null, broadcasterSocketId: null, mutedForBroadcaster: true },
    2: { id: 2, status: "free", callerName: null, callerSocketId: null, producerSocketId: null, broadcasterSocketId: null, mutedForBroadcaster: true },
    3: { id: 3, status: "free", callerName: null, callerSocketId: null, producerSocketId: null, broadcasterSocketId: null, mutedForBroadcaster: true },
    4: { id: 4, status: "free", callerName: null, callerSocketId: null, producerSocketId: null, broadcasterSocketId: null, mutedForBroadcaster: true }
  },
  waitingCallers: [] // { socketId, name, topic, joinedAt }
};

// קריאה ל-Google Apps Script
async function callGas(payload) {
  if (typeof fetch !== "function") {
    throw new Error("נדרשת גרסת Node.js שתומכת ב-fetch (מומלץ Node 18+)");
  }
  const res = await fetch(GAS_URL, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload)
  });
  return await res.json();
}

function getActiveCounts() {
  let liveProducers = 0;
  let liveBroadcasters = 0;
  const connectedList = [];

  for (const [socketId, u] of state.users.entries()) {
    connectedList.push({
      socketId,
      username: u.username,
      role: u.role,
      mode: u.mode,
      canControlByProducer: u.canControlByProducer,
      screenState: u.screenState
    });
    if (u.mode === "LIVE") {
      if (u.role === "producer") liveProducers++;
      if (u.role === "broadcaster") liveBroadcasters++;
    }
  }
  return { liveProducers, liveBroadcasters, connectedList };
}

function broadcastSnapshot() {
  const { liveProducers, liveBroadcasters, connectedList } = getActiveCounts();
  io.emit("system_state", {
    channel: state.channel,
    isBroadcastStopped: state.isBroadcastStopped,
    liveProducers,
    liveBroadcasters,
    users: connectedList,
    lines: state.lines,
    waitingCallers: state.waitingCallers
  });
}

function releaseLine(lineId) {
  const line = state.lines[lineId];
  if (!line) return;
  if (line.callerSocketId) {
    io.to(line.callerSocketId).emit("call_ended", { lineId });
  }
  line.status = "free";
  line.callerName = null;
  line.callerSocketId = null;
  line.producerSocketId = null;
  line.broadcasterSocketId = null;
  line.mutedForBroadcaster = true;
}

// בדיקת בריאות השרת (ל-Render ולניטור)
app.get("/", (req, res) => {
  res.send("Radio server is running! Use /health to check status.");
});

app.get("/health", (req, res) => {
  res.json({ ok: true, status: "alive", timestamp: Date.now() });
});

// התחברות והרשאות מול Google Sheets
app.post("/api/login", async (req, res) => {
  try {
    const { username, password } = req.body;
    const result = await callGas({ action: "login", username, password });
    res.json(result);
  } catch (err) {
    res.status(500).json({ success: false, error: err.message });
  }
});

app.post("/api/users/create", async (req, res) => {
  try {
    const result = await callGas({ action: "createUser", ...req.body });
    res.json(result);
  } catch (err) {
    res.status(500).json({ success: false, error: err.message });
  }
});

app.post("/api/users/permission", async (req, res) => {
  try {
    const result = await callGas({ action: "toggleCreatePermission", ...req.body });
    res.json(result);
  } catch (err) {
    res.status(500).json({ success: false, error: err.message });
  }
});

app.post("/api/users/list", async (req, res) => {
  try {
    const result = await callGas({ action: "getUsers", ...req.body });
    res.json(result);
  } catch (err) {
    res.status(500).json({ success: false, error: err.message });
  }
});

app.post("/api/quotas/temp", async (req, res) => {
  try {
    const result = await callGas({ action: "setTempQuota", ...req.body });
    broadcastSnapshot();
    res.json(result);
  } catch (err) {
    res.status(500).json({ success: false, error: err.message });
  }
});

app.get("/api/quotas", async (req, res) => {
  try {
    const result = await callGas({ action: "getQuotas" });
    res.json(result);
  } catch (err) {
    res.status(500).json({ success: false, error: err.message });
  }
});

app.post("/api/folders/ensure", async (req, res) => {
  try {
    const result = await callGas({ action: "ensureBroadcasterFolder", ...req.body });
    res.json(result);
  } catch (err) {
    res.status(500).json({ success: false, error: err.message });
  }
});

app.post("/api/folders/subfolder", async (req, res) => {
  try {
    const result = await callGas({ action: "createSubFolder", ...req.body });
    res.json(result);
  } catch (err) {
    res.status(500).json({ success: false, error: err.message });
  }
});

app.post("/api/folders/tree", async (req, res) => {
  try {
    const result = await callGas({ action: "listFoldersAndFiles", ...req.body });
    res.json(result);
  } catch (err) {
    res.status(500).json({ success: false, error: err.message });
  }
});

// תקשורת בזמן אמת - Socket.io
io.on("connection", (socket) => {
  // כניסת איש צוות לאפליקציה (במצב לא משדר עד לבחירה)
  socket.on("staff_join", async ({ username, role, desiredMode }) => {
    let assignedMode = "NOT_BROADCASTING";
    let quotaInfo = { maxProducers: 2, maxBroadcasters: 3 };

    try {
      const q = await callGas({ action: "getQuotas" });
      if (q.success) quotaInfo = q;
    } catch (_) {}

    const { liveProducers, liveBroadcasters } = getActiveCounts();

    if (desiredMode === "LIVE") {
      if (role === "producer" && liveProducers < quotaInfo.maxProducers) {
        assignedMode = "LIVE";
      } else if (role === "broadcaster" && liveBroadcasters < quotaInfo.maxBroadcasters) {
        assignedMode = "LIVE";
      } else if (role === "main_admin" || role === "admin") {
        assignedMode = "LIVE";
      }
    }

    if (role === "broadcaster" && assignedMode === "LIVE") {
      try {
        await callGas({ action: "ensureBroadcasterFolder", username });
      } catch (_) {}
    }

    state.users.set(socket.id, {
      username,
      role,
      mode: assignedMode,
      canControlByProducer: false,
      screenState: { activeTab: "studio", folderId: null }
    });

    socket.emit("staff_mode_updated", {
      mode: assignedMode,
      reason:
        desiredMode === "LIVE" && assignedMode === "NOT_BROADCASTING"
          ? "המכסה הפעילה מלאה כרגע – נכנסת למצב 'לא משדר'"
          : null
    });

    broadcastSnapshot();
  });

  // שינוי מצב בין "משדר" ל"לא משדר"
  socket.on("set_broadcast_mode", async ({ targetMode }) => {
    const u = state.users.get(socket.id);
    if (!u) return;

    if (targetMode === "NOT_BROADCASTING") {
      u.mode = "NOT_BROADCASTING";
      socket.emit("staff_mode_updated", { mode: "NOT_BROADCASTING", reason: null });
      broadcastSnapshot();
      return;
    }

    let quotaInfo = { maxProducers: 2, maxBroadcasters: 3 };
    try {
      const q = await callGas({ action: "getQuotas" });
      if (q.success) quotaInfo = q;
    } catch (_) {}

    const { liveProducers, liveBroadcasters } = getActiveCounts();
    if (u.role === "producer" && liveProducers >= quotaInfo.maxProducers) {
      socket.emit("staff_mode_updated", {
        mode: "NOT_BROADCASTING",
        reason: `הגעת למכסת המפיקים המותרת (${quotaInfo.maxProducers})`
      });
      return;
    }
    if (u.role === "broadcaster" && liveBroadcasters >= quotaInfo.maxBroadcasters) {
      socket.emit("staff_mode_updated", {
        mode: "NOT_BROADCASTING",
        reason: `הגעת למכסת השדרנים המותרת (${quotaInfo.maxBroadcasters})`
      });
      return;
    }

    u.mode = "LIVE";
    if (u.role === "broadcaster") {
      try {
        await callGas({ action: "ensureBroadcasterFolder", username: u.username });
      } catch (_) {}
    }

    socket.emit("staff_mode_updated", { mode: "LIVE", reason: null });
    broadcastSnapshot();
  });

  // עצירה/הפעלה של השידור הראשי (הפקה / מנהל ראשי)
  socket.on("toggle_broadcast_stop", ({ stop }) => {
    const u = state.users.get(socket.id);
    if (!u) return;
    if (u.role === "main_admin" || u.role === "admin" || u.role === "producer") {
      state.isBroadcastStopped = Boolean(stop);
      broadcastSnapshot();
    }
  });

  // מאזין מהאתר מבקש לעלות לשידור
  socket.on("listener_request_call", ({ name, topic }) => {
    const callerName = (name || "מאזין").trim().slice(0, 40);
    const callerTopic = (topic || "שיחה לשידור").trim().slice(0, 80);
    state.waitingCallers.push({
      socketId: socket.id,
      name: callerName,
      topic: callerTopic,
      joinedAt: Date.now()
    });
    broadcastSnapshot();
  });

  // מפיק מעביר מאזין לקו 1..4 במצב סינון (שדרן לא שומע, מנהל ראשי יכול להאזין)
  socket.on("producer_answer_line", ({ lineId, callerSocketId }) => {
    const u = state.users.get(socket.id);
    const line = state.lines[lineId];
    if (!u || !line || line.status !== "free") return;

    const idx = state.waitingCallers.findIndex((c) => c.socketId === callerSocketId);
    const caller = idx >= 0 ? state.waitingCallers[idx] : { socketId: callerSocketId, name: "מאזין" };
    if (idx >= 0) state.waitingCallers.splice(idx, 1);

    line.status = "screening_producer";
    line.callerName = caller.name;
    line.callerSocketId = caller.socketId;
    line.producerSocketId = socket.id;
    line.broadcasterSocketId = null;
    line.mutedForBroadcaster = true;

    io.to(caller.socketId).emit("call_connected_to_producer", { lineId });
    broadcastSnapshot();
  });

  // מפיק מעביר שיחה מקו לשדרן (מצב שיחה עם שדרן)
  socket.on("producer_transfer_to_broadcaster", ({ lineId, broadcasterSocketId }) => {
    const u = state.users.get(socket.id);
    const line = state.lines[lineId];
    if (!u || !line || !line.callerSocketId) return;

    line.status = "with_broadcaster";
    line.broadcasterSocketId = broadcasterSocketId || null;
    line.mutedForBroadcaster = false;

    io.to(line.callerSocketId).emit("call_transferred_to_broadcaster", { lineId });
    broadcastSnapshot();
  });

  // השתקת/פתיחת מאזין לשדרן בקו
  socket.on("set_line_broadcaster_mute", ({ lineId, muted }) => {
    const line = state.lines[lineId];
    if (!line) return;
    line.mutedForBroadcaster = Boolean(muted);
    broadcastSnapshot();
  });

  // ניתוק קו שיחה 1..4
  socket.on("hangup_line", ({ lineId }) => {
    releaseLine(lineId);
    broadcastSnapshot();
  });

  // איתות WebRTC לאודיו בין מאזין, מפיק, שדרן ומנהל ראשי (מאזין לשיחת סינון)
  socket.on("webrtc_signal", ({ toSocketId, data, context }) => {
    io.to(toSocketId).emit("webrtc_signal", {
      fromSocketId: socket.id,
      data,
      context
    });
  });

  // הודעות צ'אט מהאתר לצוות
  socket.on("listener_chat_message", ({ senderName, text }) => {
    const cleanText = String(text || "").trim().slice(0, 300);
    if (!cleanText) return;
    io.emit("chat_message", {
      id: `${Date.now()}_${Math.random().toString(36).slice(2, 7)}`,
      sender: String(senderName || "מאזין").trim().slice(0, 35),
      text: cleanText,
      time: new Date().toLocaleTimeString("he-IL", { hour: "2-digit", minute: "2-digit" })
    });
  });

  // עדכון מצב מסך של משתמש והרשאת שליטה למפיק (כשהשדרן מאפשר)
  socket.on("update_screen_state", ({ screenState, allowProducerControl }) => {
    const u = state.users.get(socket.id);
    if (!u) return;
    if (screenState) u.screenState = { ...u.screenState, ...screenState };
    if (typeof allowProducerControl === "boolean") {
      u.canControlByProducer = allowProducerControl;
    }
    broadcastSnapshot();
  });

  // מפיק שולט מרחוק במסך של שדרן שהפעיל הרשאת שליטה
  socket.on("producer_remote_action", ({ broadcasterSocketId, actionPayload }) => {
    const producer = state.users.get(socket.id);
    const target = state.users.get(broadcasterSocketId);
    if (!producer || !target) return;
    if (!target.canControlByProducer) {
      socket.emit("remote_control_denied", { message: "השדרן לא הפעיל אפשרות שליטה כרגע" });
      return;
    }
    io.to(broadcasterSocketId).emit("apply_remote_action", {
      byProducer: producer.username,
      actionPayload
    });
  });

  socket.on("disconnect", () => {
    state.users.delete(socket.id);
    state.waitingCallers = state.waitingCallers.filter((c) => c.socketId !== socket.id);
    for (const id of [1, 2, 3, 4]) {
      const l = state.lines[id];
      if (l.callerSocketId === socket.id) {
        releaseLine(id);
      }
    }
    broadcastSnapshot();
  });
});

server.listen(PORT, () => {
  console.log(`Radio server running on port ${PORT}`);
});
