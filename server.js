const express = require("express");
const http = require("http");
const cors = require("cors");
const { Server } = require("socket.io");

const app = express();
const server = http.createServer(app);

app.use(cors());
app.use(express.json({ limit: "50mb" }));

const io = new Server(server, {
  cors: {
    origin: "*",
    methods: ["GET", "POST"]
  }
});

const PORT = process.env.PORT || 3000;

// --- הגדרות משתמשים ומכסות ---
const usersDb = [
  { username: "admin", password: "123", role: "main_admin", canCreateUsers: true },
  { username: "producer1", password: "123", role: "producer", canCreateUsers: false },
  { username: "dj1", password: "123", role: "broadcaster", canCreateUsers: false }
];

const BASE_QUOTAS = {
  broadcaster: 3,
  producer: 2
};

const tempQuotaBoosts = {
  broadcaster: { extra: 0, expiresAt: 0 },
  producer: { extra: 0, expiresAt: 0 }
};

function getEffectiveQuota(roleType) {
  const base = BASE_QUOTAS[roleType] || 99;
  const boost = tempQuotaBoosts[roleType];
  if (boost && boost.expiresAt > Date.now()) {
    return base + boost.extra;
  }
  return base;
}

// --- מצב המערכת ---
const connectedUsers = new Map(); // socketId -> user state
const connectedListeners = new Map(); // socketId -> listener info
const waitingCallers = []; // [{ socketId, name, topic }]
let peakListeners = 0;

function createInitialLines() {
  const lines = {};
  for (let i = 1; i <= 6; i++) {
    lines[i] = {
      id: i,
      status: "free", // free | green_room | screening_producer | with_broadcaster
      callerSocketId: null,
      callerName: "",
      callerTopic: "",
      mutedForBroadcaster: false
    };
  }
  return lines;
}

const systemState = {
  isBroadcastStopped: false,
  studioVideoActive: false,
  studioVideoMode: "none",
  nowPlayingTrack: "",
  nowPlayingArtist: "לא ידוע",
  nowPlayingAlbum: "לא ידוע",
  schedules: [],
  driveRecordings: [],
  driveVideos: [],
  activePoll: null,
  videoBroadcastState: {
    layoutMode: "single",
    videoFilter: "none",
    primaryAudioSource: "mixer",
    videoQuality: "720p",
    videoFps: 24,
    mirrorCamera: false,
    activeClip: null,
    liveOverlays: []
  },
  lines: createInitialLines()
};

function buildSystemStatePayload() {
  const usersList = Array.from(connectedUsers.values());
  const liveBroadcasters = usersList.filter(
    (u) => u.mode === "LIVE" && u.role === "broadcaster"
  ).length;
  const liveProducers = usersList.filter(
    (u) => u.mode === "LIVE" && u.role === "producer"
  ).length;
  const liveListeners = connectedListeners.size;

  if (liveListeners > peakListeners) {
    peakListeners = liveListeners;
  }

  return {
    isBroadcastStopped: systemState.isBroadcastStopped,
    studioVideoActive: systemState.studioVideoActive,
    studioVideoMode: systemState.studioVideoMode,
    nowPlayingTrack: systemState.nowPlayingTrack,
    nowPlayingArtist: systemState.nowPlayingArtist,
    nowPlayingAlbum: systemState.nowPlayingAlbum,
    liveListeners,
    peakListeners,
    liveBroadcasters,
    liveProducers,
    users: usersList,
    waitingCallers: [...waitingCallers],
    lines: systemState.lines,
    schedules: systemState.schedules,
    driveRecordings: systemState.driveRecordings,
    driveVideos: systemState.driveVideos,
    activePoll: systemState.activePoll,
    videoBroadcastState: systemState.videoBroadcastState
  };
}

function broadcastState() {
  io.emit("system_state", buildSystemStatePayload());
}

function nowTimeStr() {
  return new Date().toLocaleTimeString("he-IL", { hour: "2-digit", minute: "2-digit" });
}

// --- נתיבי REST API ---
app.get("/", (req, res) => {
  res.send("Radio Shimon Server is running");
});

app.post("/api/login", (req, res) => {
  const { username, password } = req.body || {};
  const found = usersDb.find(
    (u) => u.username === username && u.password === password
  );
  if (!found) {
    return res.json({ success: false, error: "שם משתמש או סיסמה שגויים" });
  }
  return res.json({
    success: true,
    user: {
      username: found.username,
      role: found.role,
      canCreateUsers: Boolean(found.canCreateUsers)
    },
    schedules: systemState.schedules,
    recordings: systemState.driveRecordings,
    videos: systemState.driveVideos
  });
});

app.post("/api/users/list", (req, res) => {
  const { requester } = req.body || {};
  const adminUser = usersDb.find((u) => u.username === requester);
  if (!adminUser || adminUser.role !== "main_admin") {
    return res.json({ success: false, error: "אין הרשאה" });
  }
  return res.json({
    success: true,
    users: usersDb.map((u) => ({
      username: u.username,
      role: u.role,
      canCreateUsers: Boolean(u.canCreateUsers)
    })),
    schedules: systemState.schedules
  });
});

app.post("/api/users/create", (req, res) => {
  const { requester, newUsername, newPassword, newRole } = req.body || {};
  const creator = usersDb.find((u) => u.username === requester);
  if (!creator || (creator.role !== "main_admin" && !creator.canCreateUsers)) {
    return res.json({ success: false, error: "אין הרשאה ליצור משתמשים" });
  }
  if (!newUsername || !newPassword || !newRole) {
    return res.json({ success: false, error: "יש למלא את כל השדות" });
  }
  if (usersDb.some((u) => u.username === newUsername)) {
    return res.json({ success: false, error: "שם המשתמש כבר קיים" });
  }
  usersDb.push({
    username: newUsername,
    password: newPassword,
    role: newRole,
    canCreateUsers: false
  });
  return res.json({ success: true });
});

app.post("/api/users/permission", (req, res) => {
  const { requester, targetUser, allowCreate } = req.body || {};
  const adminUser = usersDb.find((u) => u.username === requester);
  if (!adminUser || adminUser.role !== "main_admin") {
    return res.json({ success: false, error: "אין הרשאה" });
  }
  const target = usersDb.find((u) => u.username === targetUser);
  if (!target) {
    return res.json({ success: false, error: "משתמש לא נמצא" });
  }
  target.canCreateUsers = Boolean(allowCreate);
  return res.json({ success: true });
});

app.post("/api/quotas/temp", (req, res) => {
  const { requester, roleType, extraCount, durationMinutes } = req.body || {};
  const adminUser = usersDb.find((u) => u.username === requester);
  if (!adminUser || adminUser.role !== "main_admin") {
    return res.json({ success: false, error: "אין הרשאה" });
  }
  if (!["broadcaster", "producer"].includes(roleType)) {
    return res.json({ success: false, error: "סוג תפקיד לא תקין" });
  }
  const extra = Math.max(1, Number(extraCount || 1));
  const mins = Math.max(1, Number(durationMinutes || 30));
  tempQuotaBoosts[roleType] = {
    extra,
    expiresAt: Date.now() + mins * 60 * 1000
  };
  broadcastState();
  return res.json({ success: true });
});

app.post("/api/schedules/add", (req, res) => {
  const { requester, day, startTime, endTime, broadcaster, programTitle, notes } = req.body || {};
  const adminUser = usersDb.find((u) => u.username === requester);
  if (!adminUser || adminUser.role !== "main_admin") {
    return res.json({ success: false, error: "אין הרשאה" });
  }
  const slot = {
    id: `slot_${Date.now()}_${Math.floor(Math.random() * 1000)}`,
    day: day || "כל יום",
    startTime,
    endTime,
    broadcaster,
    programTitle,
    notes: notes || ""
  };
  systemState.schedules.push(slot);
  io.emit("schedules_updated", { schedules: systemState.schedules });
  broadcastState();
  return res.json({ success: true, schedules: systemState.schedules });
});

app.post("/api/schedules/delete", (req, res) => {
  const { requester, slotId } = req.body || {};
  const adminUser = usersDb.find((u) => u.username === requester);
  if (!adminUser || adminUser.role !== "main_admin") {
    return res.json({ success: false, error: "אין הרשאה" });
  }
  systemState.schedules = systemState.schedules.filter((s) => s.id !== slotId);
  io.emit("schedules_updated", { schedules: systemState.schedules });
  broadcastState();
  return res.json({ success: true, schedules: systemState.schedules });
});

// נתיבי ברירת מחדל לתיקיות/הקלטות/סרטונים אם אין חיבור חיצוני
app.post("/api/folders/tree", (req, res) => {
  const { username } = req.body || {};
  res.json({
    success: true,
    publicFolder: {
      id: "public_root",
      name: "תיקייה_ציבורית_מעברונים",
      subfolders: [],
      files: []
    },
    personalFolder: {
      id: `personal_${username || "user"}`,
      name: `שדרן_${username || "user"}`,
      subfolders: [],
      files: []
    }
  });
});

app.post("/api/recordings/save", (req, res) => {
  const { title, recordedBy } = req.body || {};
  const item = {
    id: `rec_${Date.now()}`,
    title: title || "הקלטת שידור",
    recordedBy: recordedBy || "אולפן",
    dateStr: new Date().toLocaleString("he-IL")
  };
  systemState.driveRecordings.unshift(item);
  broadcastState();
  return res.json({ success: true, recordings: systemState.driveRecordings });
});

app.post("/api/recordings/list", (req, res) => {
  return res.json({ success: true, recordings: systemState.driveRecordings });
});

app.post("/api/videos/list", (req, res) => {
  return res.json({ success: true, videos: systemState.driveVideos });
});

app.post("/api/videos/upload", (req, res) => {
  const { fileName } = req.body || {};
  if (!fileName) return res.json({ success: false, error: "חסר שם קובץ" });
  systemState.driveVideos.unshift({
    id: `vid_${Date.now()}`,
    name: fileName
  });
  broadcastState();
  return res.json({ success: true, videos: systemState.driveVideos });
});

// --- אירועי Socket.IO ---
io.on("connection", (socket) => {
  socket.on("staff_join", ({ username, role, desiredMode }) => {
    let finalMode = "NOT_BROADCASTING";
    let reason = "";

    if (desiredMode === "LIVE") {
      if (role === "broadcaster" || role === "producer") {
        const activeCount = Array.from(connectedUsers.values()).filter(
          (u) => u.mode === "LIVE" && u.role === role && u.socketId !== socket.id
        ).length;
        const limit = getEffectiveQuota(role);
        if (activeCount < limit) {
          finalMode = "LIVE";
        } else {
          reason = `הגעת למכסת ${role === "broadcaster" ? "השדרנים" : "המפיקים"} המשדרים (${limit}). נכנסת למצב לא משדר.`;
        }
      } else {
        finalMode = "LIVE";
      }
    }

    connectedUsers.set(socket.id, {
      socketId: socket.id,
      username,
      role,
      mode: finalMode,
      canControlByProducer: true
    });

    socket.emit("staff_mode_updated", { mode: finalMode, reason });
    if (finalMode === "LIVE" && ["broadcaster", "main_admin", "admin"].includes(role)) {
      io.emit("broadcaster_stream_available", { broadcasterSocketId: socket.id });
    }
    broadcastState();
  });

  socket.on("set_broadcast_mode", ({ targetMode }) => {
    const u = connectedUsers.get(socket.id);
    if (!u) return;

    if (targetMode !== "LIVE") {
      u.mode = "NOT_BROADCASTING";
      socket.emit("staff_mode_updated", { mode: "NOT_BROADCASTING", reason: "" });
      broadcastState();
      return;
    }

    if (u.role === "broadcaster" || u.role === "producer") {
      const activeCount = Array.from(connectedUsers.values()).filter(
        (other) => other.mode === "LIVE" && other.role === u.role && other.socketId !== socket.id
      ).length;
      const limit = getEffectiveQuota(u.role);
      if (activeCount >= limit) {
        socket.emit("staff_mode_updated", {
          mode: u.mode,
          reason: `לא ניתן לעבור למצב משדר — מכסת ${u.role === "broadcaster" ? "השדרנים" : "המפיקים"} (${limit}) מלאה.`
        });
        return;
      }
    }

    u.mode = "LIVE";
    socket.emit("staff_mode_updated", { mode: "LIVE", reason: "" });
    if (["broadcaster", "main_admin", "admin"].includes(u.role)) {
      io.emit("broadcaster_stream_available", { broadcasterSocketId: socket.id });
    }
    broadcastState();
  });

  socket.on("broadcaster_live_ready", () => {
    io.emit("broadcaster_stream_available", { broadcasterSocketId: socket.id });
  });

  socket.on("toggle_broadcast_stop", ({ stop }) => {
    const u = connectedUsers.get(socket.id);
    if (!u || !["main_admin", "admin", "producer"].includes(u.role)) return;
    systemState.isBroadcastStopped = Boolean(stop);
    broadcastState();
  });

  socket.on("update_screen_state", ({ allowProducerControl }) => {
    const u = connectedUsers.get(socket.id);
    if (!u) return;
    u.canControlByProducer = Boolean(allowProducerControl);
    broadcastState();
  });

  socket.on("studio_video_state", ({ active, mode }) => {
    systemState.studioVideoActive = Boolean(active);
    systemState.studioVideoMode = active ? (mode || "camera") : "none";
    io.emit("studio_video_updated", {
      active: systemState.studioVideoActive,
      mode: systemState.studioVideoMode,
      broadcasterSocketId: socket.id
    });
    broadcastState();
  });

  socket.on("update_video_broadcast_state", (patch) => {
    systemState.videoBroadcastState = {
      ...systemState.videoBroadcastState,
      ...(patch || {})
    };
    broadcastState();
  });

  socket.on("broadcaster_now_playing", ({ trackName, artist, album, byUser }) => {
    systemState.nowPlayingTrack = String(trackName || "").trim();
    systemState.nowPlayingArtist = String(artist || "").trim() || "לא ידוע";
    systemState.nowPlayingAlbum = String(album || "").trim() || "לא ידוע";
    io.emit("now_playing_track", {
      trackName: systemState.nowPlayingTrack,
      artist: systemState.nowPlayingArtist,
      album: systemState.nowPlayingAlbum,
      byUser: byUser || ""
    });
    broadcastState();
  });

  socket.on("trigger_sound_fx", ({ fxKey, fxLabel }) => {
    io.emit("sound_fx_triggered", { fxKey, fxLabel });
  });

  // --- מאזינים וקווי שיחה 1–6 ---
  socket.on("listener_join", ({ name }) => {
    connectedListeners.set(socket.id, { socketId: socket.id, name: name || "מאזין" });
    broadcastState();
  });

  socket.on("listener_leave", () => {
    connectedListeners.delete(socket.id);
    const idx = waitingCallers.findIndex((c) => c.socketId === socket.id);
    if (idx >= 0) waitingCallers.splice(idx, 1);
    for (const id of Object.keys(systemState.lines)) {
      if (systemState.lines[id].callerSocketId === socket.id) {
        systemState.lines[id] = {
          id: Number(id),
          status: "free",
          callerSocketId: null,
          callerName: "",
          callerTopic: "",
          mutedForBroadcaster: false
        };
      }
    }
    broadcastState();
  });

  socket.on("listener_request_call", ({ name, topic }) => {
    if (waitingCallers.some((c) => c.socketId === socket.id)) return;
    waitingCallers.push({
      socketId: socket.id,
      name: name || "מאזין",
      topic: topic || "שיחה לשידור"
    });
    broadcastState();
  });

  socket.on("producer_answer_line", ({ lineId, callerSocketId, greenRoomOnly }) => {
    const u = connectedUsers.get(socket.id);
    if (!u || !["producer", "admin", "main_admin"].includes(u.role)) return;
    const line = systemState.lines[lineId];
    if (!line || line.status !== "free") return;

    const qIdx = waitingCallers.findIndex((c) => c.socketId === callerSocketId);
    if (qIdx < 0) return;
    const [caller] = waitingCallers.splice(qIdx, 1);

    const stage = greenRoomOnly ? "green_room" : "screening_producer";
    line.status = stage;
    line.callerSocketId = caller.socketId;
    line.callerName = caller.name;
    line.callerTopic = caller.topic;
    line.mutedForBroadcaster = true;

    io.to(caller.socketId).emit("call_connected_to_producer", { lineId, stage });
    broadcastState();
  });

  socket.on("producer_move_to_screening", ({ lineId }) => {
    const u = connectedUsers.get(socket.id);
    if (!u || !["producer", "admin", "main_admin"].includes(u.role)) return;
    const line = systemState.lines[lineId];
    if (!line || line.status === "free") return;
    line.status = "screening_producer";
    if (line.callerSocketId) {
      io.to(line.callerSocketId).emit("call_connected_to_producer", {
        lineId,
        stage: "screening_producer"
      });
    }
    broadcastState();
  });

  socket.on("producer_transfer_to_broadcaster", ({ lineId }) => {
    const u = connectedUsers.get(socket.id);
    if (!u || !["producer", "admin", "main_admin"].includes(u.role)) return;
    const line = systemState.lines[lineId];
    if (!line || line.status === "free") return;
    line.status = "with_broadcaster";
    line.mutedForBroadcaster = false;
    if (line.callerSocketId) {
      io.to(line.callerSocketId).emit("call_transferred_to_broadcaster", { lineId });
    }
    broadcastState();
  });

  socket.on("set_line_broadcaster_mute", ({ lineId, muted }) => {
    const u = connectedUsers.get(socket.id);
    if (!u || !["broadcaster", "producer", "admin", "main_admin"].includes(u.role)) return;
    const line = systemState.lines[lineId];
    if (!line || line.status === "free") return;
    line.mutedForBroadcaster = Boolean(muted);
    broadcastState();
  });

  socket.on("hangup_line", ({ lineId }) => {
    const line = systemState.lines[lineId];
    if (!line) return;
    const callerSock = line.callerSocketId;
    systemState.lines[lineId] = {
      id: Number(lineId),
      status: "free",
      callerSocketId: null,
      callerName: "",
      callerTopic: "",
      mutedForBroadcaster: false
    };
    if (callerSock) {
      io.to(callerSock).emit("call_ended", { lineId });
    }
    broadcastState();
  });

  // --- איתות WebRTC ---
  socket.on("webrtc_signal", ({ toSocketId, data, context }) => {
    if (!toSocketId) return;
    io.to(toSocketId).emit("webrtc_signal", {
      fromSocketId: socket.id,
      data,
      context: context || "broadcast_stream"
    });
  });

  // --- צ'אט ---
  socket.on("listener_chat_message", ({ senderName, text }) => {
    if (!text) return;
    io.emit("chat_message", {
      time: nowTimeStr(),
      sender: senderName || "מאזין",
      text: String(text).trim()
    });
  });

  // --- סקרים ---
  socket.on("create_poll", ({ question, options }) => {
    const u = connectedUsers.get(socket.id);
    if (!u || !["producer", "broadcaster", "admin", "main_admin"].includes(u.role)) return;
    systemState.activePoll = {
      question: String(question).trim(),
      options: (options || []).map((label) => ({ label: String(label).trim(), votes: 0 })),
      totalVotes: 0,
      voters: []
    };
    broadcastState();
  });

  socket.on("vote_poll", ({ optionIndex }) => {
    const poll = systemState.activePoll;
    if (!poll || !poll.options[optionIndex]) return;
    if (poll.voters.includes(socket.id)) return;
    poll.voters.push(socket.id);
    poll.options[optionIndex].votes += 1;
    poll.totalVotes += 1;
    broadcastState();
  });

  socket.on("close_poll", () => {
    const u = connectedUsers.get(socket.id);
    if (!u || !["producer", "broadcaster", "admin", "main_admin"].includes(u.role)) return;
    systemState.activePoll = null;
    broadcastState();
  });

  // --- שליטת מפיק בשדרן ---
  socket.on("producer_remote_action", ({ broadcasterSocketId, actionPayload }) => {
    const sender = connectedUsers.get(socket.id);
    if (!sender || !["producer", "admin", "main_admin"].includes(sender.role)) {
      return;
    }
    const target = connectedUsers.get(broadcasterSocketId);
    if (!target) {
      socket.emit("remote_control_denied", { message: "השדרן לא מחובר כרגע" });
      return;
    }
    if (target.canControlByProducer === false && sender.role === "producer") {
      socket.emit("remote_control_denied", { message: "השדרן ביטל אפשרות שליטה מרחוק" });
      return;
    }

    // אם המפיק הפעיל שיר מהדרייב אצל השדרן — עדכן מיידית את מצב השיר המשודר על שם השדרן
    if (actionPayload && actionPayload.commandType === "play_drive_track") {
      systemState.nowPlayingTrack = actionPayload.fileName || "";
      systemState.nowPlayingArtist = actionPayload.artist || "לא ידוע";
      systemState.nowPlayingAlbum = actionPayload.album || "לא ידוע";
      io.emit("now_playing_track", {
        trackName: systemState.nowPlayingTrack,
        artist: systemState.nowPlayingArtist,
        album: systemState.nowPlayingAlbum,
        byUser: target.username
      });
    }

    io.to(broadcasterSocketId).emit("apply_remote_action", {
      byProducer: sender.username,
      actionPayload
    });
  });

  socket.on("disconnect", () => {
    connectedUsers.delete(socket.id);
    connectedListeners.delete(socket.id);
    const wIdx = waitingCallers.findIndex((c) => c.socketId === socket.id);
    if (wIdx >= 0) waitingCallers.splice(wIdx, 1);
    for (const id of Object.keys(systemState.lines)) {
      if (systemState.lines[id].callerSocketId === socket.id) {
        systemState.lines[id] = {
          id: Number(id),
          status: "free",
          callerSocketId: null,
          callerName: "",
          callerTopic: "",
          mutedForBroadcaster: false
        };
      }
    }
    broadcastState();
  });
});

server.listen(PORT, () => {
  console.log(`Server listening on port ${PORT}`);
});
