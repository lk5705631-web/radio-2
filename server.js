const express = require("express");
const cors = require("cors");

const app = express();
const PORT = process.env.PORT || 3000;
const APPS_SCRIPT_URL = String(process.env.APPS_SCRIPT_URL || "").trim();

app.use(cors());
app.use(express.json());
app.use(express.static("public"));

let broadcastState = {
  isBroadcastStopped: false,
  liveBroadcasters: 0,
  liveProducers: 0,
  updatedAt: new Date().toISOString()
};

async function callAppsScript(payload) {
  if (!APPS_SCRIPT_URL) {
    return {
      success: false,
      error: "חסרה כתובת APPS_SCRIPT_URL בשרת"
    };
  }

  const response = await fetch(APPS_SCRIPT_URL, {
    method: "POST",
    headers: {
      "Content-Type": "application/json"
    },
    body: JSON.stringify(payload || {}),
    redirect: "follow"
  });

  const text = await response.text();
  try {
    return JSON.parse(text);
  } catch (_) {
    return {
      success: false,
      error: "תגובה לא תקינה מ-Apps Script"
    };
  }
}

app.get("/api/status", (req, res) => {
  res.json({
    ...broadcastState,
    appsScriptConfigured: Boolean(APPS_SCRIPT_URL)
  });
});

app.post("/api/broadcast/state", (req, res) => {
  const { isBroadcastStopped, liveBroadcasters, liveProducers } = req.body || {};
  if (typeof isBroadcastStopped === "boolean") {
    broadcastState.isBroadcastStopped = isBroadcastStopped;
  }
  if (typeof liveBroadcasters === "number") {
    broadcastState.liveBroadcasters = Math.max(0, liveBroadcasters);
  }
  if (typeof liveProducers === "number") {
    broadcastState.liveProducers = Math.max(0, liveProducers);
  }
  broadcastState.updatedAt = new Date().toISOString();
  res.json({ success: true, state: broadcastState });
});

app.post("/api/login", async (req, res) => {
  const { username, password } = req.body || {};
  const data = await callAppsScript({
    action: "login",
    username,
    password
  });
  res.json(data);
});

app.post("/api/tree", async (req, res) => {
  const { username } = req.body || {};
  const data = await callAppsScript({
    action: "get_tree",
    username
  });
  res.json(data);
});

app.post("/api/subfolder", async (req, res) => {
  const { parentFolderId, folderName, username } = req.body || {};
  const data = await callAppsScript({
    action: "create_subfolder",
    parentFolderId,
    folderName,
    username
  });
  res.json(data);
});

app.post("/api/file/delete", async (req, res) => {
  const { fileId, username } = req.body || {};
  const data = await callAppsScript({
    action: "delete_file",
    fileId,
    username
  });
  res.json(data);
});

app.post("/api/config", async (req, res) => {
  const { requester, key, value } = req.body || {};
  if (key !== undefined) {
    const updated = await callAppsScript({
      action: "set_config",
      requester,
      key,
      value
    });
    return res.json(updated);
  }
  const data = await callAppsScript({
    action: "get_config"
  });
  res.json(data);
});

app.post("/api/users", async (req, res) => {
  const { requester } = req.body || {};
  const data = await callAppsScript({
    action: "list_users",
    requester
  });
  res.json(data);
});

app.post("/api/users/create", async (req, res) => {
  const { requester, newUsername, newPassword, newRole } = req.body || {};
  const data = await callAppsScript({
    action: "create_user",
    requester,
    newUsername,
    newPassword,
    newRole
  });
  res.json(data);
});

app.post("/api/users/permission", async (req, res) => {
  const { requester, targetUser, allowCreate } = req.body || {};
  const data = await callAppsScript({
    action: "set_permission",
    requester,
    targetUser,
    allowCreate
  });
  res.json(data);
});

app.post("/api/cleanup", async (req, res) => {
  const data = await callAppsScript({
    action: "run_cleanup"
  });
  res.json(data);
});

app.listen(PORT, () => {
  console.log(`Radio Shimon server running on port ${PORT}`);
});
