const express = require("express");
const http = require("http");
const cors = require("cors");
const { Server } = require("socket.io");

const app = express();
app.use(cors({ origin: "*" }));
app.use(express.json());

const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: "*", methods: ["GET", "POST"] }
});

const PORT = process.env.PORT || 3000;
const APPS_SCRIPT_URL = process.env.APPS_SCRIPT_URL || "";

// משתמשים ברירת מחדל (ניתן להחליף לסיסמאות משלך או לטעון ממשתני סביבה)
const users = [
  {
    username: "admin",
    password: process.env.ADMIN_PASSWORD || "1234",
    role: "main_admin",
    canCreateUsers: true
  },
  {
    username: "producer1",
    password: process.env.PRODUCER_PASSWORD || "1234",
    role: "producer",
    canCreateUsers: false
  },
  {
    username: "broadcaster1",
    password: process.env.BROADCASTER_PASSWORD || "1234",
    role: "broadcaster",
    canCreateUsers: false
  }
];

const quotas = {
  broadcaster: { base: 3, tempExtra: 0, expiresAt: 0 },
  producer: { base: 2, tempExtra: 0, expiresAt: 0 }
};

let isBroadcastStopped = false;
const connectedStaff = new Map(); // socketId -> { socketId, username, role, mode, canControlByProducer }
const waitingCallers = new Map(); // socketId -> { socketId, name, topic }

const lines = {
  1: { id: 1, status: "free", callerSocketId: null, callerName: null, mutedForBroadcaster: false },
  2: { id: 2, status: "free", callerSocketId: null, callerName: null, mutedForBroadcaster: false },
  3: { id: 3, status: "free", callerSocketId: null, callerName: null, mutedForBroadcaster: false },
  4: { id: 4, status: "free", callerSocketId: null, callerName: null, mutedForBroadcaster: false }
};

function getActiveQuota(roleType) {
  const q = quotas[roleType];
  if (!q) return 99;
  if (q.tempExtra > 0 && Date.now() > q.expiresAt) {
    q.tempExtra = 0;
    q.expiresAt = 0;
  }
  return q.base + q.tempExtra;
}

function getSystemState() {
  const allUsers = Array.from(connectedStaff.values());
  const liveBroadcasters = allUsers.filter((u) => u.role === "broadcaster" && u.mode === "LIVE").length;
  const liveProducers = allUsers.filter((u) => u.role === "producer" && u.mode === "LIVE").length;

  return {
    isBroadcastStopped,
    liveBroadcasters,
    liveProducers,
    waitingCallers: Array.from(waitingCallers.values()),
    lines,
    users: allUsers
  };
}

function broadcastState() {
  io.emit("system_state", getSystemState());
}

function formatTimeNow() {
  return new Date().toLocaleTimeString("he-IL", { hour: "2-digit", minute: "2-digit", second: "2-digit" });
}

// --- API Routes ---
app.get("/api/status", (req, res) => {
  const st = getSystemState();
  res.json({
    success: true,
    isBroadcastStopped: st.isBroadcastStopped,
    liveBroadcasters: st.liveBroadcasters,
    liveProducers: st.liveProducers
  });
});

app.post("/api/login", (req, res) => {
  const { username, password } = req.body || {};
  const found = users.find((u) => u.username === username && u.password === password);
  if (!found) {
    return res.json({ success: false, error: "שם משתמש או סיסמה שגויים" });
  }
  return res.json({
    success: true,
    user: {
      username: found.username,
      role: found.role,
      canCreateUsers: Boolean(found.canCreateUsers)
    }
  });
});

app.post("/api/users/list", (req, res) => {
  const { requester } = req.body || {};
  const reqUser = users.find((u) => u.username === requester);
  if (!reqUser || reqUser.role !== "main_admin") {
    return res.json({ success: false, error: "אין הרשאה לצפות במשתמשים" });
  }
  return res.json({
    success: true,
    users: users.map((u) => ({
      username: u.username,
      role: u.role,
      canCreateUsers: Boolean(u.canCreateUsers)
    }))
  });
});

app.post("/api/users/create", (req, res) => {
  const { requester, newUsername, newPassword, newRole } = req.body || {};
  const reqUser = users.find((u) => u.username === requester);
  if (!reqUser || (reqUser.role !== "main_admin" && !reqUser.canCreateUsers)) {
    return res.json({ success: false, error: "אין הרשאה ליצור משתמש" });
  }
  if (!newUsername || !newPassword || !newRole) {
    return res.json({ success: false, error: "יש למלא שם משתמש, סיסמה ותפקיד" });
  }
  if (users.some((u) => u.username === newUsername)) {
    return res.json({ success: false, error: "שם המשתמש כבר קיים" });
  }
  if (reqUser.role !== "main_admin" && !["broadcaster", "producer"].includes(newRole)) {
    return res.json({ success: false, error: "ניתן ליצור רק שדרן או מפיק" });
  }
  users.push({
    username: newUsername,
    password: newPassword,
    role: newRole,
    canCreateUsers: false
  });
  return res.json({ success: true });
});

app.post("/api/users/permission", (req, res) => {
  const { requester, targetUser, allowCreate } = req.body || {};
  const reqUser = users.find((u) => u.username === requester);
  if (!reqUser || reqUser.role !== "main_admin") {
    return res.json({ success: false, error: "רק מנהל ראשי יכול לשנות הרשאות" });
  }
  const target = users.find((u) => u.username === targetUser);
  if (!target) {
    return res.json({ success: false, error: "המשתמש לא נמצא" });
  }
  target.canCreateUsers = Boolean(allowCreate);
  return res.json({ success: true });
});

app.post("/api/quotas/temp", (req, res) => {
  const { requester, roleType, extraCount, durationMinutes } = req.body || {};
  const reqUser = users.find((u) => u.username === requester);
  if (!reqUser || reqUser.role !== "main_admin") {
    return res.json({ success: false, error: "רק מנהל ראשי יכול לשנות מכסות" });
  }
  if (!quotas[roleType]) {
    return res.json({ success: false, error: "סוג תפקיד לא תקין" });
  }
  const addNum = Math.max(1, Number(extraCount || 1));
  const mins = Math.max(1, Number(durationMinutes || 30));
  quotas[roleType].tempExtra = addNum;
  quotas[roleType].expiresAt = Date.now() + mins * 60 * 1000;
  broadcastState();
  return res.json({ success: true });
});

async function proxyToAppsScript(payload) {
  if (!APPS_SCRIPT_URL) {
    return {
      success: true,
      publicFolder: { id: "public_demo", name: "תיקייה_ציבורית_מעברונים", subfolders: [], files: [] },
      personalFolder: { id: "personal_demo", name: `שדרן_${payload.username || "user"}`, subfolders: [], files: [] }
    };
  }
  const response = await fetch(APPS_SCRIPT_URL, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload)
  });
  return response.json();
}

app.post("/api/folders/tree", async (req, res) => {
  try {
    const { username } = req.body || {};
    const data = await proxyToAppsScript({ action: "get_tree", username });
    return res.json(data);
  } catch (_) {
    return res.json({ success: false, error: "שגיאה בטעינת עץ התיקיות מהדרייב" });
  }
});

app.post("/api/folders/subfolder", async (req, res) => {
  try {
    const { parentFolderId, folderName } = req.body || {};
    const data = await proxyToAppsScript({ action: "create_subfolder", parentFolderId, folderName });
    return res.json(data);
  } catch (_) {
    return res.json({ success: false, error: "שגיאה ביצירת תת-תיקייה בדרייב" });
  }
});

// --- Socket.IO Events ---
io.on("connection", (socket) => {
  socket.emit("system_state", getSystemState());

  socket.on("staff_join", ({ username, role, desiredMode }) => {
    const existing = connectedStaff.get(socket.id);
    const entry = {
      socketId: socket.id,
      username: username || "צוות",
      role: role || "broadcaster",
      mode: "NOT_BROADCASTING",
      canControlByProducer: existing ? existing.canControlByProducer : false
    };

    if (desiredMode === "LIVE") {
      if (["broadcaster", "producer"].includes(entry.role)) {
        const currentLive = Array.from(connectedStaff.values()).filter(
          (u) => u.role === entry.role && u.mode === "LIVE" && u.socketId !== socket.id
        ).length;
        const limit = getActiveQuota(entry.role);
        if (currentLive < limit) {
          entry.mode = "LIVE";
          socket.emit("staff_mode_updated", { mode: "LIVE" });
        } else {
          socket.emit("staff_mode_updated", {
            mode: "NOT_BROADCASTING",
            reason: "הגעת למכסת המשדרים הפעילים כרגע"
          });
        }
      } else {
        entry.mode = "LIVE";
        socket.emit("staff_mode_updated", { mode: "LIVE" });
      }
    } else {
      socket.emit("staff_mode_updated", { mode: entry.mode });
    }

    connectedStaff.set(socket.id, entry);
    broadcastState();
  });

  socket.on("set_broadcast_mode", ({ targetMode }) => {
    const entry = connectedStaff.get(socket.id);
    if (!entry) return;

    if (targetMode !== "LIVE") {
      entry.mode = "NOT_BROADCASTING";
      socket.emit("staff_mode_updated", { mode: "NOT_BROADCASTING" });
      broadcastState();
      return;
    }

    if (["broadcaster", "producer"].includes(entry.role)) {
      const currentLive = Array.from(connectedStaff.values()).filter(
        (u) => u.role === entry.role && u.mode === "LIVE" && u.socketId !== socket.id
      ).length;
      const limit = getActiveQuota(entry.role);
      if (currentLive >= limit) {
        socket.emit("staff_mode_updated", {
          mode: "NOT_BROADCASTING",
          reason: "אין מקום פנוי במכסת המשדרים כרגע"
        });
        return;
      }
    }

    entry.mode = "LIVE";
    socket.emit("staff_mode_updated", { mode: "LIVE" });
    broadcastState();
  });

  socket.on("broadcaster_live_ready", ({ username }) => {
    const entry = connectedStaff.get(socket.id);
    if (entry) {
      entry.mode = "LIVE";
      if (username) entry.username = username;
    }
    io.emit("broadcaster_stream_available", { broadcasterSocketId: socket.id });
    broadcastState();
  });

  socket.on("toggle_broadcast_stop", ({ stop }) => {
    const entry = connectedStaff.get(socket.id);
    if (!entry || !["main_admin", "admin", "producer"].includes(entry.role)) return;
    isBroadcastStopped = Boolean(stop);
    broadcastState();
  });

  socket.on("update_screen_state", ({ allowProducerControl }) => {
    const entry = connectedStaff.get(socket.id);
    if (!entry) return;
    entry.canControlByProducer = Boolean(allowProducerControl);
    broadcastState();
  });

  socket.on("producer_remote_action", ({ broadcasterSocketId, actionPayload }) => {
    const sender = connectedStaff.get(socket.id);
    const target = connectedStaff.get(broadcasterSocketId);
    if (!sender || sender.role !== "producer") return;
    if (!target || !target.canControlByProducer) {
      socket.emit("remote_control_denied", { message: "המשתמש לא אישר שליטה מרחוק" });
      return;
    }
    io.to(broadcasterSocketId).emit("apply_remote_action", {
      byProducer: sender.username,
      actionPayload
    });
  });

  // --- קווי מאזינים 1-4 ---
  socket.on("listener_request_call", ({ name, topic }) => {
    waitingCallers.set(socket.id, {
      socketId: socket.id,
      name: name || "מאזין",
      topic: topic || "שיחה לשידור"
    });
    broadcastState();
  });

  socket.on("listener_mic_ready", () => {
    broadcastState();
  });

  socket.on("producer_answer_line", ({ lineId, callerSocketId }) => {
    const line = lines[lineId];
    const caller = waitingCallers.get(callerSocketId);
    if (!line || line.status !== "free" || !caller) return;

    waitingCallers.delete(callerSocketId);
    line.status = "screening_producer";
    line.callerSocketId = caller.socketId;
    line.callerName = caller.name;

    io.to(caller.socketId).emit("call_connected_to_producer", { lineId });
    broadcastState();
  });

  socket.on("producer_transfer_to_broadcaster", ({ lineId }) => {
    const line = lines[lineId];
    if (!line || line.status === "free") return;
    line.status = "with_broadcaster";
    if (line.callerSocketId) {
      io.to(line.callerSocketId).emit("call_transferred_to_broadcaster", { lineId });
    }
    broadcastState();
  });

  socket.on("set_line_broadcaster_mute", ({ lineId, muted }) => {
    const line = lines[lineId];
    if (!line || line.status === "free") return;
    line.mutedForBroadcaster = Boolean(muted);
    broadcastState();
  });

  socket.on("hangup_line", ({ lineId }) => {
    const line = lines[lineId];
    if (!line || line.status === "free") return;
    const prevCallerId = line.callerSocketId;
    line.status = "free";
    line.callerSocketId = null;
    line.callerName = null;
    line.mutedForBroadcaster = false;

    if (prevCallerId) {
      io.to(prevCallerId).emit("call_ended", { lineId });
    }
    broadcastState();
  });

  // --- צ'אט ---
  socket.on("listener_chat_message", ({ senderName, text }) => {
    if (!text || !String(text).trim()) return;
    io.emit("chat_message", {
      time: formatTimeNow(),
      sender: senderName || "מאזין",
      text: String(text).trim()
    });
  });

  // --- WebRTC Signaling ---
  socket.on("webrtc_signal", ({ toSocketId, data, context }) => {
    if (!toSocketId || !data) return;
    io.to(toSocketId).emit("webrtc_signal", {
      fromSocketId: socket.id,
      data,
      context: context || "broadcast_stream"
    });
  });

  socket.on("disconnect", () => {
    connectedStaff.delete(socket.id);
    waitingCallers.delete(socket.id);

    for (const id of [1, 2, 3, 4]) {
      if (lines[id].callerSocketId === socket.id) {
        lines[id].status = "free";
        lines[id].callerSocketId = null;
        lines[id].callerName = null;
        lines[id].mutedForBroadcaster = false;
      }
    }
    broadcastState();
  });
});

server.listen(PORT, () => {
  console.log(`Radio Shimon server running on port ${PORT}`);
});
