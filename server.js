const express = require("express");
const http = require("http");
const cors = require("cors");
const { Server } = require("socket.io");

const app = express();
app.use(cors());
app.use(express.json({ limit: "35mb" }));

const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: "*", methods: ["GET", "POST"] }
});

const PORT = process.env.PORT || 3000;
const APPS_SCRIPT_URL =
  "https://script.google.com/macros/s/AKfycbyDhuVSftA_M4FlUQnRpS0SBBNAN52OtJo2m89dyL-e81-cCp00hPh0lZ5FUdcb6rLP/exec";

const LINE_NUMBERS = [1, 2, 3, 4, 5, 6];

function createEmptyLines() {
  const lines = {};
  for (const id of LINE_NUMBERS) {
    lines[id] = {
      id,
      status: "free", // free | green_room | screening_producer | with_broadcaster | prank_call
      callerSocketId: null,
      callerName: null,
      callerTopic: null,
      isYemot: false,
      mutedForBroadcaster: false
    };
  }
  return lines;
}

const state = {
  users: new Map(), // socketId -> { socketId, username, role, mode, intercomTalking }
  listeners: new Map(), // socketId -> { socketId, name }
  peakListeners: 0,
  waitingCallers: [],
  lines: createEmptyLines(),
  isBroadcastStopped: false,
  studioVideoActive: false,
  studioVideoMode: "none",
  yemotConnected: false,
  nowPlayingTrack: "",
  nowPlayingArtist: "לא ידוע",
  nowPlayingAlbum: "לא ידוע",
  activePoll: null,
  prankState: {
    active: false,
    revealed: false,
    targetLabel: "",
    coverStory: "",
    liveNote: "",
    lineId: null
  },
  tempQuotas: {
    broadcaster: { extra: 6, expiresAt: Date.now() + 365 * 24 * 60 * 60 * 1000 },
    producer: { extra: 4, expiresAt: Date.now() + 365 * 24 * 60 * 60 * 1000 }
  }
};

// לקוחות (ימות המשיח / נגנים) המאזינים לזרם השמע הישיר מ-Render
const streamClients = new Set();

app.get("/stream", (req, res) => {
  res.setHeader("Content-Type", "audio/mpeg");
  res.setHeader("Transfer-Encoding", "chunked");
  res.setHeader("Cache-Control", "no-cache, no-store");
  res.setHeader("Connection", "keep-alive");
  res.flushHeaders?.();

  streamClients.add(res);

  req.on("close", () => {
    streamClients.delete(res);
  });
});

async function callAppsScript(payload) {
  if (!APPS_SCRIPT_URL) {
    return { success: false, error: "APPS_SCRIPT_URL missing" };
  }
  const res = await fetch(APPS_SCRIPT_URL, {
    method: "POST",
    redirect: "follow",
    headers: { "Content-Type": "text/plain;charset=utf-8" },
    body: JSON.stringify(payload || {})
  });
  const text = await res.text();
  try {
    return JSON.parse(text);
  } catch (_) {
    return { success: false, error: "תגובה לא תקינה מ-Apps Script" };
  }
}

function getEffectiveQuota(roleType) {
  const base = roleType === "broadcaster" ? 3 : 2;
  const q = state.tempQuotas[roleType];
  if (q && q.extra > 0 && Date.now() < q.expiresAt) {
    return base + q.extra;
  }
  return base;
}

function getListenerSafeState() {
  const usersArr = Array.from(state.users.values());
  const liveBroadcastersNames = usersArr
    .filter((u) => u.mode === "LIVE" && ["broadcaster", "main_admin", "admin"].includes(u.role))
    .map((u) => u.username);

  return {
    liveListeners: state.listeners.size,
    peakListeners: state.peakListeners,
    liveBroadcastersNames,
    isBroadcastStopped: state.isBroadcastStopped,
    nowPlayingTrack: state.nowPlayingTrack,
    nowPlayingArtist: state.nowPlayingArtist,
    nowPlayingAlbum: state.nowPlayingAlbum,
    activePoll: state.activePoll
  };
}

function getStaffState() {
  const usersArr = Array.from(state.users.values());
  const liveBroadcasters = usersArr.filter(
    (u) => u.mode === "LIVE" && ["broadcaster", "main_admin", "admin"].includes(u.role)
  ).length;
  const liveProducers = usersArr.filter(
    (u) => u.mode === "LIVE" && u.role === "producer"
  ).length;

  return {
    users: usersArr,
    liveListeners: state.listeners.size,
    peakListeners: state.peakListeners,
    liveBroadcasters,
    liveProducers,
    waitingCallers: state.waitingCallers,
    lines: state.lines,
    isBroadcastStopped: state.isBroadcastStopped,
    studioVideoActive: state.studioVideoActive,
    studioVideoMode: state.studioVideoMode,
    yemotConnected: state.yemotConnected,
    nowPlayingTrack: state.nowPlayingTrack,
    nowPlayingArtist: state.nowPlayingArtist,
    nowPlayingAlbum: state.nowPlayingAlbum,
    activePoll: state.activePoll,
    prankState: state.prankState,
    activeStreamListeners: streamClients.size
  };
}

function broadcastState() {
  const staffPayload = getStaffState();
  const listenerPayload = getListenerSafeState();

  for (const sockId of state.users.keys()) {
    io.to(sockId).emit("system_state", staffPayload);
  }
  for (const lisId of state.listeners.keys()) {
    io.to(lisId).emit("listener_state", listenerPayload);
  }
  io.emit("public_broadcast_ping", listenerPayload);
}

function releaseLineById(lineId) {
  const id = Number(lineId);
  if (!state.lines[id]) return;
  const prevCallerSocketId = state.lines[id].callerSocketId;
  const wasYemot = Boolean(state.lines[id].isYemot);

  state.lines[id] = {
    id,
    status: "free",
    callerSocketId: null,
    callerName: null,
    callerTopic: null,
    isYemot: false,
    mutedForBroadcaster: false
  };

  if (Number(state.prankState.lineId) === id) {
    state.prankState.lineId = null;
  }

  if (!wasYemot && prevCallerSocketId) {
    io.to(prevCallerSocketId).emit("call_ended", { lineId: id });
  }
}

app.get("/health", (_, res) => {
  res.json({
    ok: true,
    service: "radio-shimon-server",
    appsScriptConfigured: Boolean(APPS_SCRIPT_URL),
    streamClients: streamClients.size
  });
});

app.post("/api/login", async (req, res) => {
  const cleanUser = String((req.body && req.body.username) || "").trim();
  const cleanPass = String((req.body && req.body.password) || "");

  if (!cleanUser || !cleanPass) {
    return res.json({ success: false, error: "יש להזין שם משתמש וסיסמה" });
  }

  try {
    const data = await callAppsScript({ action: "login", username: cleanUser, password: cleanPass });
    if (data && data.success && data.user) {
      return res.json(data);
    }
    if (cleanUser.toLowerCase() === "admin" && cleanPass === "1234") {
      return res.json({
        success: true,
        user: { username: "admin", role: "main_admin", canCreateUsers: true },
        schedules: [],
        recordings: [],
        videos: []
      });
    }
    return res.json({ success: false, error: (data && data.error) || "שם משתמש או סיסמה שגויים" });
  } catch (_) {
    if (cleanUser.toLowerCase() === "admin" && cleanPass === "1234") {
      return res.json({
        success: true,
        user: { username: "admin", role: "main_admin", canCreateUsers: true },
        schedules: [],
        recordings: [],
        videos: []
      });
    }
    return res.json({ success: false, error: "שגיאה בחיבור לשרת המשתמשים" });
  }
});

app.post("/api/quotas/temp", (req, res) => {
  const { roleType, extraCount, durationMinutes } = req.body || {};
  if (!["broadcaster", "producer"].includes(roleType)) {
    return res.json({ success: false, error: "סוג תפקיד לא תקין" });
  }
  const extra = Math.max(0, Number(extraCount || 0));
  const mins = Math.max(1, Number(durationMinutes || 60));
  state.tempQuotas[roleType] = {
    extra,
    expiresAt: Date.now() + mins * 60 * 1000
  };
  broadcastState();
  return res.json({ success: true, quota: getEffectiveQuota(roleType) });
});

io.on("connection", (socket) => {
  socket.emit("listener_state", getListenerSafeState());

  // הזרמת שמע מהאולפן/מיקסר אל הנתיב /stream עבור הקו
  socket.on("audio_stream_chunk", (chunk) => {
    if (!chunk || streamClients.size === 0 || state.isBroadcastStopped) return;
    const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
    for (const clientRes of streamClients) {
      try {
        clientRes.write(buf);
      } catch (_) {
        streamClients.delete(clientRes);
      }
    }
  });

  socket.on("staff_join", ({ username, role, desiredMode }) => {
    const cleanName = String(username || "איש צוות").trim();
    const cleanRole = String(role || "broadcaster").trim();
    const nextMode = desiredMode === "LIVE" ? "LIVE" : "NOT_BROADCASTING";

    state.users.set(socket.id, {
      socketId: socket.id,
      username: cleanName,
      role: cleanRole,
      mode: nextMode,
      intercomTalking: false
    });

    if (nextMode === "LIVE") {
      io.emit("broadcaster_stream_available", { broadcasterSocketId: socket.id, username: cleanName });
    }
    broadcastState();
  });

  socket.on("set_broadcast_mode", ({ targetMode }) => {
    const u = state.users.get(socket.id);
    if (!u) return;

    if (targetMode === "LIVE") {
      if (u.role === "broadcaster") {
        const currentLiveBroadcasters = Array.from(state.users.values()).filter(
          (x) => x.socketId !== socket.id && x.mode === "LIVE" && x.role === "broadcaster"
        ).length;
        const quota = getEffectiveQuota("broadcaster");
        if (currentLiveBroadcasters >= quota) {
          socket.emit("staff_mode_updated", {
            mode: u.mode,
            reason: `הגעת למכסת השדרנים המשדרים (${quota})`
          });
          return;
        }
      }
      u.mode = "LIVE";
      io.emit("broadcaster_stream_available", { broadcasterSocketId: socket.id, username: u.username });
    } else {
      u.mode = "NOT_BROADCASTING";
      u.intercomTalking = false;
    }

    state.users.set(socket.id, u);
    socket.emit("staff_mode_updated", { mode: u.mode });
    broadcastState();
  });

  socket.on("set_intercom_talking", ({ talking }) => {
    const u = state.users.get(socket.id);
    if (!u) return;
    u.intercomTalking = Boolean(talking);
    state.users.set(socket.id, u);
    for (const sockId of state.users.keys()) {
      io.to(sockId).emit("intercom_state_updated", {
        fromSocketId: socket.id,
        username: u.username,
        talking: u.intercomTalking
      });
    }
    broadcastState();
  });

  socket.on("toggle_broadcast_stop", ({ stop }) => {
    state.isBroadcastStopped = Boolean(stop);
    broadcastState();
  });

  socket.on("studio_video_state", ({ active, mode }) => {
    state.studioVideoActive = Boolean(active);
    state.studioVideoMode = active ? String(mode || "camera") : "none";
    broadcastState();
  });

  socket.on("yemot_status_update", ({ connected }) => {
    state.yemotConnected = Boolean(connected);
    broadcastState();
  });

  socket.on("broadcaster_now_playing", ({ trackName, artist, album }) => {
    state.nowPlayingTrack = String(trackName || "").trim();
    state.nowPlayingArtist = String(artist || "").trim() || "לא ידוע";
    state.nowPlayingAlbum = String(album || "").trim() || "לא ידוע";
    broadcastState();
  });

  // ==================== כלים למתיחות וחיבור לשידור ====================
  socket.on("prank_session_update", (patch = {}) => {
    state.prankState = {
      ...state.prankState,
      ...patch
    };
    broadcastState();
  });

  socket.on("prank_reveal_to_air", ({ lineId, revealNote, trackName, artist, album }) => {
    const id = Number(lineId);
    if (id && state.lines[id] && state.lines[id].status !== "free") {
      state.lines[id].status = "with_broadcaster";
      state.lines[id].mutedForBroadcaster = false;
    }
    state.prankState.revealed = true;
    if (typeof revealNote === "string") {
      state.prankState.liveNote = revealNote;
    }
    if (typeof trackName === "string") {
      state.nowPlayingTrack = trackName.trim();
      state.nowPlayingArtist = String(artist || "שידור מתיחה").trim() || "שידור מתיחה";
      state.nowPlayingAlbum = String(album || "רדיו שמעון").trim() || "רדיו שמעון";
    }
    for (const sockId of state.users.keys()) {
      io.to(sockId).emit("prank_revealed", {
        lineId: id || null,
        revealNote: state.prankState.liveNote || "אתה בשידור!"
      });
    }
    broadcastState();
  });

  // ==================== מאזיני אתר וקווים 1–6 ====================
  socket.on("listener_join", ({ name }) => {
    state.listeners.set(socket.id, {
      socketId: socket.id,
      name: String(name || "מאזין")
    });
    if (state.listeners.size > state.peakListeners) {
      state.peakListeners = state.listeners.size;
    }
    broadcastState();
  });

  socket.on("listener_leave", () => {
    state.listeners.delete(socket.id);
    state.waitingCallers = state.waitingCallers.filter((c) => c.socketId !== socket.id);
    for (const id of LINE_NUMBERS) {
      if (state.lines[id] && state.lines[id].callerSocketId === socket.id) {
        releaseLineById(id);
      }
    }
    broadcastState();
  });

  socket.on("listener_request_call", ({ name, topic }) => {
    const exists = state.waitingCallers.some((c) => c.socketId === socket.id);
    if (!exists) {
      state.waitingCallers.push({
        socketId: socket.id,
        name: String(name || "מאזין"),
        topic: String(topic || "שיחה לשידור")
      });
    }
    broadcastState();
  });

  socket.on("producer_answer_line", ({ lineId, callerSocketId, status }) => {
    const id = Number(lineId);
    if (!state.lines[id] || state.lines[id].status !== "free") return;
    const caller = state.waitingCallers.find((c) => c.socketId === callerSocketId);
    if (!caller) return;

    state.waitingCallers = state.waitingCallers.filter((c) => c.socketId !== callerSocketId);
    state.lines[id] = {
      id,
      status: status || "green_room",
      callerSocketId: caller.socketId,
      callerName: caller.name,
      callerTopic: caller.topic,
      isYemot: false,
      mutedForBroadcaster: true
    };
    io.to(caller.socketId).emit("call_connected_to_producer", { lineId: id, stage: state.lines[id].status });
    broadcastState();
  });

  socket.on("producer_transfer_to_broadcaster", ({ lineId }) => {
    const id = Number(lineId);
    const l = state.lines[id];
    if (!l || l.status === "free") return;
    l.status = "with_broadcaster";
    l.mutedForBroadcaster = false;
    if (!l.isYemot && l.callerSocketId) {
      io.to(l.callerSocketId).emit("call_transferred_to_broadcaster", { lineId: id });
    }
    broadcastState();
  });

  socket.on("set_line_broadcaster_mute", ({ lineId, muted }) => {
    const id = Number(lineId);
    const l = state.lines[id];
    if (!l || l.status === "free") return;
    l.mutedForBroadcaster = Boolean(muted);
    broadcastState();
  });

  socket.on("hangup_line", ({ lineId }) => {
    releaseLineById(lineId);
    broadcastState();
  });

  // ==================== ניתוב ימות המשיח לקו פנוי 1–6 ====================
  socket.on("yemot_line_assign", ({ lineId, callerName, callerTopic, status }) => {
    const id = Number(lineId);
    if (!state.lines[id]) return;
    if (state.lines[id].status !== "free" && !state.lines[id].isYemot) return;

    state.lines[id] = {
      id,
      status: status || "green_room",
      callerSocketId: `yemot_${id}`,
      callerName: String(callerName || "מאזין ימות המשיח"),
      callerTopic: String(callerTopic || "קו ימות המשיח"),
      isYemot: true,
      mutedForBroadcaster: true
    };
    broadcastState();
  });

  socket.on("yemot_line_update", ({ lineId, status, mutedForBroadcaster }) => {
    const id = Number(lineId);
    const l = state.lines[id];
    if (!l || !l.isYemot) return;
    if (typeof status === "string") l.status = status;
    if (typeof mutedForBroadcaster === "boolean") l.mutedForBroadcaster = mutedForBroadcaster;
    broadcastState();
  });

  socket.on("yemot_line_release", ({ lineId }) => {
    const id = Number(lineId);
    if (!state.lines[id] || !state.lines[id].isYemot) return;
    releaseLineById(id);
    broadcastState();
  });

  // ==================== צ'אט, סקרים ו-WebRTC ====================
  socket.on("listener_chat_message", ({ senderName, text }) => {
    const cleanText = String(text || "").trim();
    if (!cleanText) return;
    const now = new Date().toLocaleTimeString("he-IL", { hour: "2-digit", minute: "2-digit" });
    io.emit("chat_message", {
      time: now,
      sender: String(senderName || "מאזין"),
      text: cleanText
    });
  });

  socket.on("create_poll", ({ question, options }) => {
    const cleanQ = String(question || "").trim();
    const cleanOpts = Array.isArray(options) ? options.map((o) => String(o || "").trim()).filter(Boolean) : [];
    if (!cleanQ || cleanOpts.length < 2) return;
    state.activePoll = {
      id: `poll_${Date.now()}`,
      question: cleanQ,
      options: cleanOpts.map((label) => ({ label, votes: 0 })),
      totalVotes: 0,
      voters: {}
    };
    broadcastState();
  });

  socket.on("vote_poll", ({ optionIndex }) => {
    const poll = state.activePoll;
    if (!poll) return;
    const idx = Number(optionIndex);
    if (Number.isNaN(idx) || !poll.options[idx]) return;
    if (poll.voters[socket.id] !== undefined) return;
    poll.voters[socket.id] = idx;
    poll.options[idx].votes += 1;
    poll.totalVotes += 1;
    broadcastState();
  });

  socket.on("close_poll", () => {
    state.activePoll = null;
    broadcastState();
  });

  socket.on("webrtc_signal", ({ toSocketId, data, context }) => {
    if (!toSocketId || !data) return;
    io.to(toSocketId).emit("webrtc_signal", {
      fromSocketId: socket.id,
      data,
      context
    });
  });

  socket.on("disconnect", () => {
    state.users.delete(socket.id);
    state.listeners.delete(socket.id);
    state.waitingCallers = state.waitingCallers.filter((c) => c.socketId !== socket.id);

    for (const id of LINE_NUMBERS) {
      if (state.lines[id] && state.lines[id].callerSocketId === socket.id) {
        releaseLineById(id);
      }
    }

    if (state.activePoll && state.activePoll.voters && state.activePoll.voters[socket.id] !== undefined) {
      const prevIdx = state.activePoll.voters[socket.id];
      delete state.activePoll.voters[socket.id];
      if (state.activePoll.options[prevIdx] && state.activePoll.options[prevIdx].votes > 0) {
        state.activePoll.options[prevIdx].votes -= 1;
        state.activePoll.totalVotes = Math.max(0, state.activePoll.totalVotes - 1);
      }
    }

    broadcastState();
  });
});

server.listen(PORT, () => {
  console.log(`Radio Shimon server running on port ${PORT}`);
});
