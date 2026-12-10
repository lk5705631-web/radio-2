const express = require("express");
const http = require("http");
const cors = require("cors");
const { Server } = require("socket.io");

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  cors: {
    origin: "*",
    methods: ["GET", "POST"]
  }
});

const PORT = process.env.PORT || 3000;
const APPS_SCRIPT_URL =
  process.env.APPS_SCRIPT_URL ||
  "https://script.google.com/macros/s/REPLACE_WITH_YOUR_DEPLOYMENT_ID/exec";

app.use(cors());
app.use(express.json({ limit: "2mb" }));

// --- מצב מערכת בזיכרון ---
const systemState = {
  isBroadcastStopped: false,
  baseQuotas: {
    producer: 2,
    broadcaster: 3
  },
  tempQuotas: {
    producer: { extra: 0, expiresAt: 0 },
    broadcaster: { extra: 0, expiresAt: 0 }
  },
  waitingCallers: [],
  lines: {
    1: createEmptyLine(1),
    2: createEmptyLine(2),
    3: createEmptyLine(3),
    4: createEmptyLine(4)
  },
  users: [] // { socketId, username, role, mode, canControlByProducer }
};

function createEmptyLine(id) {
  return {
    id,
    status: "free", // free | screening_producer | with_broadcaster
    callerSocketId: null,
    callerName: "",
    callerTopic: "",
    producerSocketId: null,
    mutedForBroadcaster: true
  };
}

function getEffectiveQuota(roleType) {
  const base = systemState.baseQuotas[roleType] || 0;
  const temp = systemState.tempQuotas[roleType];
  if (temp && temp.extra > 0 && Date.now() < temp.expiresAt) {
    return base + temp.extra;
  }
  if (temp && temp.expiresAt && Date.now() >= temp.expiresAt) {
    temp.extra = 0;
    temp.expiresAt = 0;
  }
  return base;
}

function getLiveCounts() {
  let liveProducers = 0;
  let liveBroadcasters = 0;
  for (const u of systemState.users) {
    if (u.mode === "LIVE") {
      if (u.role === "producer") liveProducers++;
      if (u.role === "broadcaster" || u.role === "main_admin" || u.role === "admin") {
        liveBroadcasters++;
      }
    }
  }
  return { liveProducers, liveBroadcasters };
}

function getPublicState() {
  const counts = getLiveCounts();
  return {
    isBroadcastStopped: systemState.isBroadcastStopped,
    liveProducers: counts.liveProducers,
    liveBroadcasters: counts.liveBroadcasters,
    quotas: {
      producerLimit: getEffectiveQuota("producer"),
      broadcasterLimit: getEffectiveQuota("broadcaster")
    },
    waitingCallers: systemState.waitingCallers,
    lines: systemState.lines,
    users: systemState.users.map((u) => ({
      socketId: u.socketId,
      username: u.username,
      role: u.role,
      mode: u.mode,
      canControlByProducer: Boolean(u.canControlByProducer)
    }))
  };
}

function broadcastSystemState() {
  io.emit("system_state", getPublicState());
}

async function callAppsScript(payload) {
  if (!APPS_SCRIPT_URL || APPS_SCRIPT_URL.includes("REPLACE_WITH_YOUR_DEPLOYMENT_ID")) {
    throw new Error("יש להגדיר APPS_SCRIPT_URL ב-Environment Variables של השרת");
  }

  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), 15000);

  try {
    const res = await fetch(APPS_SCRIPT_URL, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload || {}),
      redirect: "follow",
      signal: controller.signal
    });

    const text = await res.text();
    try {
      return JSON.parse(text);
    } catch (_) {
      return {
        success: false,
        error: "תגובה לא תקינה מ-Apps Script (ודא שהפריסה מוגדרת ל-Anyone)"
      };
    }
  } finally {
    clearTimeout(timer);
  }
}

// --- נתיבי REST ---
app.get("/api/status", (req, res) => {
  const counts = getLiveCounts();
  res.json({
    ok: true,
    isBroadcastStopped: systemState.isBroadcastStopped,
    liveBroadcasters: counts.liveBroadcasters,
    liveProducers: counts.liveProducers,
    timestamp: new Date().toISOString()
  });
});

app.post("/api/login", async (req, res) => {
  try {
    const { username, password } = req.body || {};
    const data = await callAppsScript({ action: "login", username, password });
    res.json(data);
  } catch (err) {
    res.status(500).json({ success: false, error: err.message || "שגיאה בהתחברות" });
  }
});

app.post("/api/users/list", async (req, res) => {
  try {
    const { requester } = req.body || {};
    const data = await callAppsScript({ action: "list_users", requester });
    res.json(data);
  } catch (err) {
    res.status(500).json({ success: false, error: err.message || "שגיאה בטעינת משתמשים" });
  }
});

app.post("/api/users/create", async (req, res) => {
  try {
    const { requester, newUsername, newPassword, newRole } = req.body || {};
    const data = await callAppsScript({
      action: "create_user",
      requester,
      newUsername,
      newPassword,
      newRole
    });
    res.json(data);
  } catch (err) {
    res.status(500).json({ success: false, error: err.message || "שגיאה ביצירת משתמש" });
  }
});

app.post("/api/users/permission", async (req, res) => {
  try {
    const { requester, targetUser, allowCreate } = req.body || {};
    const data = await callAppsScript({
      action: "set_permission",
      requester,
      targetUser,
      allowCreate
    });
    res.json(data);
  } catch (err) {
    res.status(500).json({ success: false, error: err.message || "שגיאה בעדכון הרשאה" });
  }
});

app.post("/api/quotas/temp", (req, res) => {
  const { roleType, extraCount, durationMinutes } = req.body || {};
  const cleanRole = roleType === "producer" ? "producer" : "broadcaster";
  const extra = Math.max(0, Number(extraCount || 0));
  const mins = Math.max(1, Number(durationMinutes || 30));

  systemState.tempQuotas[cleanRole] = {
    extra,
    expiresAt: Date.now() + mins * 60 * 1000
  };

  broadcastSystemState();
  res.json({ success: true });
});

async function handleFolderTree(req, res) {
  try {
    const { username } = req.body || {};
    const data = await callAppsScript({ action: "get_tree", username });
    res.json(data);
  } catch (err) {
    res.status(500).json({ success: false, error: err.message || "שגיאה בטעינת עץ תיקיות" });
  }
}

async function handleCreateSubfolder(req, res) {
  try {
    const { parentFolderId, folderName } = req.body || {};
    const data = await callAppsScript({
      action: "create_subfolder",
      parentFolderId,
      folderName
    });
    res.json(data);
  } catch (err) {
    res.status(500).json({ success: false, error: err.message || "שגיאה ביצירת תיקייה" });
  }
}

app.post("/api/folders/tree", handleFolderTree);
app.post("/api/tree", handleFolderTree);
app.post("/api/folders/subfolder", handleCreateSubfolder);
app.post("/api/subfolder", handleCreateSubfolder);

// --- אירועי Socket.io ---
io.on("connection", (socket) => {
  socket.emit("system_state", getPublicState());

  socket.on("staff_join", ({ username, role, desiredMode }) => {
    const cleanUser = String(username || "staff").trim();
    const cleanRole = String(role || "broadcaster").trim();
    let finalMode = "NOT_BROADCASTING";
    let reason = "";

    if (desiredMode === "LIVE") {
      const roleQuotaKey = cleanRole === "producer" ? "producer" : "broadcaster";
      const limit = getEffectiveQuota(roleQuotaKey);
      const counts = getLiveCounts();
      const currentRoleLive = roleQuotaKey === "producer" ? counts.liveProducers : counts.liveBroadcasters;

      if (currentRoleLive < limit) {
        finalMode = "LIVE";
      } else {
        reason = `המכסה למשדרים (${limit}) מלאה כרגע – נכנסת במצב לא משדר`;
      }
    }

    const existingIdx = systemState.users.findIndex((u) => u.socketId === socket.id);
    const userObj = {
      socketId: socket.id,
      username: cleanUser,
      role: cleanRole,
      mode: finalMode,
      canControlByProducer: existingIdx >= 0 ? systemState.users[existingIdx].canControlByProducer : false
    };

    if (existingIdx >= 0) {
      systemState.users[existingIdx] = userObj;
    } else {
      systemState.users.push(userObj);
    }

    socket.emit("staff_mode_updated", { mode: finalMode, reason });
    broadcastSystemState();
  });

  socket.on("set_broadcast_mode", ({ targetMode }) => {
    const user = systemState.users.find((u) => u.socketId === socket.id);
    if (!user) return;

    if (targetMode !== "LIVE") {
      user.mode = "NOT_BROADCASTING";
      socket.emit("staff_mode_updated", { mode: "NOT_BROADCASTING", reason: "" });
      broadcastSystemState();
      return;
    }

    const roleQuotaKey = user.role === "producer" ? "producer" : "broadcaster";
    const limit = getEffectiveQuota(roleQuotaKey);
    const counts = getLiveCounts();
    const currentRoleLive = roleQuotaKey === "producer" ? counts.liveProducers : counts.liveBroadcasters;

    if (user.mode === "LIVE" || currentRoleLive < limit) {
      user.mode = "LIVE";
      socket.emit("staff_mode_updated", { mode: "LIVE", reason: "" });
    } else {
      socket.emit("staff_mode_updated", {
        mode: user.mode,
        reason: `לא ניתן לעבור למצב משדר – המכסה הנוכחית (${limit}) מלאה`
      });
    }
    broadcastSystemState();
  });

  socket.on("broadcaster_live_ready", () => {
    io.emit("broadcaster_stream_available", { broadcasterSocketId: socket.id });
  });

  socket.on("toggle_broadcast_stop", ({ stop }) => {
    const user = systemState.users.find((u) => u.socketId === socket.id);
    if (!user || !["main_admin", "admin", "producer"].includes(user.role)) return;
    systemState.isBroadcastStopped = Boolean(stop);
    broadcastSystemState();
  });

  socket.on("update_screen_state", ({ allowProducerControl }) => {
    const user = systemState.users.find((u) => u.socketId === socket.id);
    if (!user) return;
    user.canControlByProducer = Boolean(allowProducerControl);
    broadcastSystemState();
  });

  socket.on("producer_remote_action", ({ broadcasterSocketId, actionPayload }) => {
    const requester = systemState.users.find((u) => u.socketId === socket.id);
    const target = systemState.users.find((u) => u.socketId === broadcasterSocketId);
    if (!requester || requester.role !== "producer" || !target || !target.canControlByProducer) {
      socket.emit("remote_control_denied", { message: "אין הרשאת שליטה מרחוק על מסך זה" });
      return;
    }
    io.to(broadcasterSocketId).emit("apply_remote_action", {
      byProducer: requester.username,
      actionPayload
    });
  });

  socket.on("listener_request_call", ({ name, topic }) => {
    const cleanName = String(name || "מאזין").trim();
    const cleanTopic = String(topic || "שיחה לשידור").trim();
    const alreadyWaiting = systemState.waitingCallers.some((c) => c.socketId === socket.id);
    if (!alreadyWaiting) {
      systemState.waitingCallers.push({
        socketId: socket.id,
        name: cleanName,
        topic: cleanTopic
      });
    }
    broadcastSystemState();
  });

  socket.on("listener_mic_ready", () => {
    broadcastSystemState();
  });

  socket.on("producer_answer_line", ({ lineId, callerSocketId }) => {
    const line = systemState.lines[lineId];
    if (!line || line.status !== "free") return;

    const callerIdx = systemState.waitingCallers.findIndex((c) => c.socketId === callerSocketId);
    const caller = callerIdx >= 0 ? systemState.waitingCallers[callerIdx] : null;
    if (callerIdx >= 0) {
      systemState.waitingCallers.splice(callerIdx, 1);
    }

    line.status = "screening_producer";
    line.callerSocketId = callerSocketId;
    line.callerName = caller ? caller.name : "מאזין";
    line.callerTopic = caller ? caller.topic : "";
    line.producerSocketId = socket.id;
    line.mutedForBroadcaster = true;

    io.to(callerSocketId).emit("call_connected_to_producer", { lineId });
    broadcastSystemState();
  });

  socket.on("producer_transfer_to_broadcaster", ({ lineId }) => {
    const line = systemState.lines[lineId];
    if (!line || line.status === "free") return;
    line.status = "with_broadcaster";
    line.mutedForBroadcaster = false;
    if (line.callerSocketId) {
      io.to(line.callerSocketId).emit("call_transferred_to_broadcaster", { lineId });
    }
    broadcastSystemState();
  });

  socket.on("set_line_broadcaster_mute", ({ lineId, muted }) => {
    const line = systemState.lines[lineId];
    if (!line || line.status === "free") return;
    line.mutedForBroadcaster = Boolean(muted);
    broadcastSystemState();
  });

  socket.on("hangup_line", ({ lineId }) => {
    const line = systemState.lines[lineId];
    if (!line) return;
    const prevCallerId = line.callerSocketId;
    systemState.lines[lineId] = createEmptyLine(lineId);
    if (prevCallerId) {
      io.to(prevCallerId).emit("call_ended", { lineId });
    }
    broadcastSystemState();
  });

  socket.on("listener_chat_message", ({ senderName, text }) => {
    const cleanText = String(text || "").trim();
    if (!cleanText) return;
    const now = new Date();
    const time = now.toTimeString().slice(0, 5);
    io.emit("chat_message", {
      sender: String(senderName || "מאזין").trim(),
      text: cleanText,
      time
    });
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
    systemState.users = systemState.users.filter((u) => u.socketId !== socket.id);
    systemState.waitingCallers = systemState.waitingCallers.filter((c) => c.socketId !== socket.id);

    for (const id of [1, 2, 3, 4]) {
      const line = systemState.lines[id];
      if (line && line.callerSocketId === socket.id) {
        systemState.lines[id] = createEmptyLine(id);
      }
    }

    broadcastSystemState();
  });
});

server.listen(PORT, () => {
  console.log(`Server listening on port ${PORT}`);
});
