const express = require("express");
const http = require("http");
const { Readable } = require("stream");
const { Server } = require("socket.io");
const cors = require("cors");

const app = express();
app.use(cors());
app.use(express.json({ limit: "30mb" }));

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
const LINE_IDS = [1, 2, 3, 4, 5, 6];

let tempExtraProducers = 0;
let tempExtraBroadcasters = 0;
let tempProducerTimer = null;
let tempBroadcasterTimer = null;

let isBroadcastStopped = false;
let nowPlayingTrack = "";
let nowPlayingArtist = "לא ידוע";
let nowPlayingAlbum = "לא ידוע";
let peakListeners = 0;
let studioVideoActive = false;
let studioVideoMode = "none";
let schedulesList = [];
let driveRecordingsList = [];
let driveVideosList = [];
let activePoll = null;

let videoBroadcastState = {
  layoutMode: "single", // "single" | "split"
  videoFilter: "none", // "none" | "grayscale" | "contrast" | "night"
  beRightBack: false,
  primaryAudioSource: "mixer", // "mixer" | "video"
  videoQuality: "720p", // "360p" | "720p" | "1080p"
  videoFps: 24,
  mirrorCamera: false,
  activeClip: null, // { id, name, streamUrl, playing, muted }
  liveOverlays: [] // מוצג למאזינים רק לאחר לחיצה על "שדר שכבה"
};

const connectedStaff = new Map();
const connectedListeners = new Map();
const waitingCallers = [];
const callLines = {};
for (const id of LINE_IDS) {
  callLines[id] = {
    id,
    status: "free",
    callerSocketId: null,
    callerName: "",
    callerTopic: "",
    mutedForBroadcaster: false
  };
}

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
  if (connectedListeners.size > peakListeners) {
    peakListeners = connectedListeners.size;
  }
  return {
    isBroadcastStopped,
    nowPlayingTrack,
    nowPlayingArtist: nowPlayingArtist || "לא ידוע",
    nowPlayingAlbum: nowPlayingAlbum || "לא ידוע",
    studioVideoActive,
    studioVideoMode,
    videoBroadcastState,
    schedules: schedulesList,
    driveRecordings: driveRecordingsList,
    driveVideos: driveVideosList,
    activePoll: activePoll
      ? {
          id: activePoll.id,
          question: activePoll.question,
          options: activePoll.options,
          totalVotes: activePoll.options.reduce((acc, o) => acc + o.votes, 0)
        }
      : null,
    liveListeners: connectedListeners.size,
    peakListeners,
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

async function refreshRecordingsFromScript() {
  try {
    if (!APPS_SCRIPT_URL) return;
    const data = await callAppsScript({ action: "list_drive_recordings" });
    if (data && data.success && Array.isArray(data.recordings)) {
      driveRecordingsList = data.recordings;
    }
  } catch (_) {}
}

async function refreshVideosFromScript() {
  try {
    if (!APPS_SCRIPT_URL) return;
    const data = await callAppsScript({ action: "list_drive_videos" });
    if (data && data.success && Array.isArray(data.videos)) {
      driveVideosList = data.videos;
    }
  } catch (_) {}
}

app.get("/", (req, res) => {
  res.send("Radio Shimon Live Server is Running");
});

app.get("/api/status", (req, res) => {
  res.json(buildPublicState());
});

app.get("/api/drive/stream/:fileId", async (req, res) => {
  try {
    const cleanId = String(req.params.fileId || "").replace(/[^a-zA-Z0-9_-]/g, "");
    if (!cleanId) {
      return res.status(400).send("Invalid file ID");
    }

    const rangeHeader = req.headers.range;
    const forwardHeaders = { "User-Agent": "Mozilla/5.0" };
    if (rangeHeader) forwardHeaders["Range"] = rangeHeader;

    const candidates = [
      `https://drive.usercontent.google.com/download?id=${encodeURIComponent(cleanId)}&export=download&confirm=t`,
      `https://drive.google.com/uc?export=download&confirm=t&id=${encodeURIComponent(cleanId)}`
    ];

    let upstream = null;
    for (const url of candidates) {
      const r = await fetch(url, { headers: forwardHeaders, redirect: "follow" });
      const cType = String(r.headers.get("content-type") || "").toLowerCase();
      if (r.ok && !cType.includes("text/html")) {
        upstream = r;
        break;
      }
    }

    if (upstream && upstream.body) {
      res.setHeader("Access-Control-Allow-Origin", "*");
      res.setHeader("Content-Type", upstream.headers.get("content-type") || "application/octet-stream");
      const contentLength = upstream.headers.get("content-length");
      const contentRange = upstream.headers.get("content-range");
      const acceptRanges = upstream.headers.get("accept-ranges");
      if (contentLength) res.setHeader("Content-Length", contentLength);
      if (contentRange) res.setHeader("Content-Range", contentRange);
      if (acceptRanges) res.setHeader("Accept-Ranges", acceptRanges);
      res.status(upstream.status);
      Readable.fromWeb(upstream.body).pipe(res);
      return;
    }

    const fallback = await callAppsScript({ action: "get_file_audio", fileId: cleanId });
    if (fallback && fallback.success && fallback.base64) {
      const buf = Buffer.from(fallback.base64, "base64");
      res.setHeader("Access-Control-Allow-Origin", "*");
      res.setHeader("Content-Type", fallback.mimeType || "application/octet-stream");
      res.setHeader("Content-Length", buf.length);
      res.status(200).send(buf);
      return;
    }

    res.status(502).send("Unable to stream Drive media");
  } catch (err) {
    res.status(500).send(err.message || "Stream proxy error");
  }
});

app.post("/api/drive/upload", async (req, res) => {
  try {
    const data = await callAppsScript({ action: "upload_audio_file", ...req.body });
    res.json(data);
  } catch (err) {
    res.status(500).json({ success: false, error: err.message });
  }
});

app.post("/api/videos/upload", async (req, res) => {
  try {
    const data = await callAppsScript({ action: "upload_video_file", ...req.body });
    if (data && data.success && Array.isArray(data.videos)) {
      driveVideosList = data.videos;
      broadcastSystemState();
    }
    res.json(data);
  } catch (err) {
    res.status(500).json({ success: false, error: err.message });
  }
});

app.post("/api/videos/list", async (req, res) => {
  try {
    await refreshVideosFromScript();
    res.json({ success: true, videos: driveVideosList });
  } catch (err) {
    res.status(500).json({ success: false, error: err.message });
  }
});

app.post("/api/recordings/save", async (req, res) => {
  try {
    const data = await callAppsScript({ action: "save_recording_to_drive", ...req.body });
    if (data && data.success && Array.isArray(data.recordings)) {
      driveRecordingsList = data.recordings;
      broadcastSystemState();
    }
    res.json(data);
  } catch (err) {
    res.status(500).json({ success: false, error: err.message });
  }
});

app.post("/api/recordings/list", async (req, res) => {
  try {
    await refreshRecordingsFromScript();
    res.json({ success: true, recordings: driveRecordingsList });
  } catch (err) {
    res.status(500).json({ success: false, error: err.message });
  }
});

app.post("/api/login", async (req, res) => {
  try {
    const { username, password } = req.body;
    const data = await callAppsScript({ action: "login", username, password });
    if (data && data.success) {
      if (Array.isArray(data.schedules)) schedulesList = data.schedules;
      if (Array.isArray(data.recordings)) driveRecordingsList = data.recordings;
      if (Array.isArray(data.videos)) driveVideosList = data.videos;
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
    const data = await callAppsScript({ action: "add_schedule_slot", ...req.body });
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
    const data = await callAppsScript({ action: "delete_schedule_slot", requester, slotId });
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

  socket.on("update_video_broadcast_state", (patch = {}) => {
    const staff = connectedStaff.get(socket.id);
    if (!staff) return;
    if (typeof patch.layoutMode === "string") videoBroadcastState.layoutMode = patch.layoutMode;
    if (typeof patch.videoFilter === "string") videoBroadcastState.videoFilter = patch.videoFilter;
    if (typeof patch.beRightBack === "boolean") videoBroadcastState.beRightBack = patch.beRightBack;
    if (typeof patch.primaryAudioSource === "string") videoBroadcastState.primaryAudioSource = patch.primaryAudioSource;
    if (typeof patch.videoQuality === "string") videoBroadcastState.videoQuality = patch.videoQuality;
    if (typeof patch.videoFps === "number") videoBroadcastState.videoFps = patch.videoFps;
    if (typeof patch.mirrorCamera === "boolean") videoBroadcastState.mirrorCamera = patch.mirrorCamera;
    if (patch.activeClip !== undefined) videoBroadcastState.activeClip = patch.activeClip;
    if (Array.isArray(patch.liveOverlays)) {
      videoBroadcastState.liveOverlays = patch.liveOverlays.map((ov) => ({
        id: String(ov.id || `ov_${Date.now()}`),
        text: String(ov.text || "").slice(0, 120),
        x: Math.max(0, Math.min(95, Number(ov.x ?? 50))),
        y: Math.max(0, Math.min(95, Number(ov.y ?? 80))),
        color: String(ov.color || "#ffffff"),
        bgColor: String(ov.bgColor || "rgba(15, 23, 42, 0.85)")
      }));
    }
    broadcastSystemState();
  });

  socket.on("create_poll", ({ question, options } = {}) => {
    const staff = connectedStaff.get(socket.id);
    if (!staff) return;
    const q = String(question || "").trim();
    const cleanOpts = Array.isArray(options)
      ? options.map((o) => String(o || "").trim()).filter(Boolean)
      : [];
    if (!q || cleanOpts.length < 2) return;

    activePoll = {
      id: `poll_${Date.now()}`,
      question: q,
      options: cleanOpts.map((label) => ({ label, votes: 0 })),
      voterSocketIds: []
    };
    broadcastSystemState();
  });

  socket.on("vote_poll", ({ optionIndex } = {}) => {
    if (!activePoll) return;
    const idx = Number(optionIndex);
    if (Number.isNaN(idx) || idx < 0 || idx >= activePoll.options.length) return;
    if (activePoll.voterSocketIds.includes(socket.id)) return;

    activePoll.voterSocketIds.push(socket.id);
    activePoll.options[idx].votes += 1;
    broadcastSystemState();
  });

  socket.on("close_poll", () => {
    const staff = connectedStaff.get(socket.id);
    if (!staff) return;
    activePoll = null;
    broadcastSystemState();
  });

  socket.on("trigger_sound_fx", ({ fxKey, fxLabel } = {}) => {
    io.emit("sound_fx_triggered", {
      fxKey: String(fxKey || ""),
      fxLabel: String(fxLabel || "אפקט")
    });
  });

  socket.on("listener_join", ({ name } = {}) => {
    connectedListeners.set(socket.id, {
      socketId: socket.id,
      name: String(name || "מאזין").slice(0, 40),
      joinedAt: Date.now()
    });
    if (connectedListeners.size > peakListeners) {
      peakListeners = connectedListeners.size;
    }
    broadcastSystemState();
  });

  socket.on("listener_leave", () => {
    if (connectedListeners.has(socket.id)) {
      connectedListeners.delete(socket.id);
      broadcastSystemState();
    }
  });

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

    if (!schedulesList.length) await refreshSchedulesFromScript();
    if (!driveRecordingsList.length) await refreshRecordingsFromScript();
    if (!driveVideosList.length) await refreshVideosFromScript();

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

  socket.on("studio_video_state", ({ active, mode } = {}) => {
    studioVideoActive = Boolean(active);
    studioVideoMode = studioVideoActive ? (mode || "camera") : "none";
    io.emit("studio_video_updated", {
      active: studioVideoActive,
      mode: studioVideoMode,
      broadcasterSocketId: socket.id
    });
    broadcastSystemState();
  });

  socket.on("broadcaster_now_playing", ({ trackName, artist, album } = {}) => {
    nowPlayingTrack = String(trackName || "").trim();
    nowPlayingArtist = String(artist || "").trim() || "לא ידוע";
    nowPlayingAlbum = String(album || "").trim() || "לא ידוע";
    io.emit("now_playing_track", {
      trackName: nowPlayingTrack,
      artist: nowPlayingArtist,
      album: nowPlayingAlbum
    });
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

  socket.on("producer_answer_line", ({ lineId, callerSocketId, greenRoomOnly = false }) => {
    const staff = connectedStaff.get(socket.id);
    if (!staff || !["producer", "admin", "main_admin"].includes(staff.role)) return;
    const line = callLines[lineId];
    if (!line || line.status !== "free") return;

    const idx = waitingCallers.findIndex((c) => c.socketId === callerSocketId);
    if (idx === -1) return;
    const [caller] = waitingCallers.splice(idx, 1);

    line.status = greenRoomOnly ? "green_room" : "screening_producer";
    line.callerSocketId = caller.socketId;
    line.callerName = caller.name;
    line.callerTopic = caller.topic;
    line.mutedForBroadcaster = true;

    io.to(caller.socketId).emit("call_connected_to_producer", {
      lineId,
      stage: line.status
    });
    broadcastSystemState();
  });

  socket.on("producer_move_to_screening", ({ lineId }) => {
    const staff = connectedStaff.get(socket.id);
    if (!staff || !["producer", "admin", "main_admin"].includes(staff.role)) return;
    const line = callLines[lineId];
    if (!line || line.status === "free") return;

    line.status = "screening_producer";
    line.mutedForBroadcaster = true;
    if (line.callerSocketId) {
      io.to(line.callerSocketId).emit("call_connected_to_producer", { lineId, stage: "screening_producer" });
    }
    broadcastSystemState();
  });

  socket.on("producer_transfer_to_broadcaster", ({ lineId }) => {
    const staff = connectedStaff.get(socket.id);
    if (!staff || !["producer", "admin", "main_admin"].includes(staff.role)) return;
    const line = callLines[lineId];
    if (!line || line.status === "free") return;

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
    if (connectedListeners.has(socket.id)) {
      connectedListeners.delete(socket.id);
    }
    const wIdx = waitingCallers.findIndex((c) => c.socketId === socket.id);
    if (wIdx !== -1) waitingCallers.splice(wIdx, 1);

    for (const id of LINE_IDS) {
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
refreshRecordingsFromScript();
refreshVideosFromScript();

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`Radio Shimon server running on port ${PORT}`);
});
