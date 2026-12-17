import express from 'express';
import { createServer as createViteServer } from 'vite';
import fs from 'fs';
import path from 'path';
import { fileURLToPath } from 'url';
import { INITIAL_EVENTS, INITIAL_ATTENDEES, INITIAL_NOTIFICATIONS, INITIAL_USERS } from './src/mockData.ts';
import { EventItem, Attendee, NotificationItem, AppUser } from './src/types.ts';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const PORT = 3000;
const app = express();

app.use(express.json({ limit: '15mb' }));

// CORS
app.use((req, res, next) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, POST, PUT, DELETE, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type, Authorization');
  if (req.method === 'OPTIONS') {
    return res.sendStatus(200);
  }
  next();
});

// Persistent File Database
const DATA_DIR = path.join(__dirname, 'data');
const DB_FILE = path.join(DATA_DIR, 'db.json');

interface DatabaseSchema {
  version: number;
  lastUpdated: number;
  events: EventItem[];
  attendees: Attendee[];
  notifications: NotificationItem[];
  users: AppUser[];
}

function loadDatabase(): DatabaseSchema {
  try {
    if (fs.existsSync(DB_FILE)) {
      const raw = fs.readFileSync(DB_FILE, 'utf-8');
      const parsed = JSON.parse(raw);
      if (parsed && Array.isArray(parsed.events)) {
        return parsed;
      }
    }
  } catch (err) {
    console.error('Error reading db.json, re-initializing from defaults:', err);
  }

  // Seed default data
  const initialDb: DatabaseSchema = {
    version: 2,
    lastUpdated: Date.now(),
    events: INITIAL_EVENTS,
    attendees: INITIAL_ATTENDEES,
    notifications: INITIAL_NOTIFICATIONS,
    users: INITIAL_USERS,
  };

  saveDatabase(initialDb);
  return initialDb;
}

function saveDatabase(data: DatabaseSchema): void {
  try {
    if (!fs.existsSync(DATA_DIR)) {
      fs.mkdirSync(DATA_DIR, { recursive: true });
    }
    fs.writeFileSync(DB_FILE, JSON.stringify(data, null, 2), 'utf-8');
  } catch (err) {
    console.error('Error saving db.json:', err);
  }
}

// In-memory cache
let db = loadDatabase();

// Connected SSE clients for real-time synchronization
const sseClients: Set<express.Response> = new Set();

function broadcastToClients(payload: Partial<DatabaseSchema>) {
  const message = `data: ${JSON.stringify({ ...payload, timestamp: Date.now() })}\n\n`;
  for (const client of sseClients) {
    try {
      client.write(message);
    } catch {
      sseClients.delete(client);
    }
  }
}

// =================== API ROUTES =================== //

// 1. SSE Stream for Real-time Database Sync
app.get('/api/sync/stream', (req, res) => {
  res.setHeader('Content-Type', 'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache');
  res.setHeader('Connection', 'keep-alive');
  res.flushHeaders?.();

  // Send current state immediately on connect
  res.write(`data: ${JSON.stringify({
    type: 'init',
    lastUpdated: db.lastUpdated,
    events: db.events,
    attendees: db.attendees,
    notifications: db.notifications,
    users: db.users,
  })}\n\n`);

  sseClients.add(res);

  // Keep-alive ping every 25 seconds
  const keepAlive = setInterval(() => {
    try {
      res.write(': keepalive\n\n');
    } catch {
      clearInterval(keepAlive);
      sseClients.delete(res);
    }
  }, 25000);

  req.on('close', () => {
    clearInterval(keepAlive);
    sseClients.delete(res);
  });
});

// 2. Full DB GET
app.get('/api/db', (req, res) => {
  return res.json({
    success: true,
    lastUpdated: db.lastUpdated,
    data: db,
  });
});

// 3. Full DB POST / Merge
app.post('/api/db', (req, res) => {
  try {
    const { events, attendees, notifications, users } = req.body || {};
    const now = Date.now();

    if (events && Array.isArray(events)) {
      db.events = events;
    }
    if (attendees && Array.isArray(attendees)) {
      db.attendees = attendees;
    }
    if (notifications && Array.isArray(notifications)) {
      db.notifications = notifications;
    }
    if (users && Array.isArray(users)) {
      db.users = users;
    }

    db.lastUpdated = now;
    saveDatabase(db);

    broadcastToClients({
      lastUpdated: now,
      events: db.events,
      attendees: db.attendees,
      notifications: db.notifications,
      users: db.users,
    });

    return res.json({
      success: true,
      lastUpdated: now,
      message: 'Cơ sở dữ liệu đã được cập nhật và đồng bộ toàn hệ thống.',
    });
  } catch (err: any) {
    console.error('API /api/db error:', err);
    return res.status(500).json({ success: false, error: err?.message || 'Server error' });
  }
});

// 4. Vercel-compatible /api/sync endpoint (supports GET & POST)
app.get('/api/sync', (req, res) => {
  const room = (req.query && req.query.room) ? String(req.query.room) : 'dhhp_main_room';
  return res.json({
    success: true,
    room,
    lastUpdated: db.lastUpdated,
    data: {
      version: db.version,
      timestamp: db.lastUpdated,
      deviceId: 'server',
      room,
      events: db.events,
      attendees: db.attendees,
      notifications: db.notifications,
      users: db.users,
    },
  });
});

app.post('/api/sync', (req, res) => {
  try {
    const body = req.body || {};
    const room = (req.query && req.query.room) ? String(req.query.room) : (body.room || 'dhhp_main_room');
    const now = Date.now();

    if (body.events && Array.isArray(body.events)) {
      db.events = body.events;
    }
    if (body.attendees && Array.isArray(body.attendees)) {
      db.attendees = body.attendees;
    }
    if (body.notifications && Array.isArray(body.notifications)) {
      db.notifications = body.notifications;
    }
    if (body.users && Array.isArray(body.users)) {
      db.users = body.users;
    }

    db.lastUpdated = now;
    saveDatabase(db);

    broadcastToClients({
      lastUpdated: now,
      events: db.events,
      attendees: db.attendees,
      notifications: db.notifications,
      users: db.users,
    });

    return res.json({
      success: true,
      room,
      lastUpdated: now,
      message: 'Đồng bộ cơ sở dữ liệu thành công.',
    });
  } catch (err: any) {
    console.error('API /api/sync error:', err);
    return res.status(400).json({ success: false, error: err?.message || 'Invalid payload' });
  }
});

// =================== VITE DEV / PROD MIDDLEWARE =================== //
async function startServer() {
  const isDev = process.env.NODE_ENV !== 'production';

  if (isDev) {
    const vite = await createViteServer({
      server: {
        middlewareMode: true,
        hmr: process.env.DISABLE_HMR !== 'true',
        watch: process.env.DISABLE_HMR === 'true' ? null : {},
      },
      appType: 'spa',
    });
    app.use(vite.middlewares);
  } else {
    const distPath = path.join(__dirname, 'dist');
    if (fs.existsSync(distPath)) {
      app.use(express.static(distPath));
      app.get('*', (req, res) => {
        res.sendFile(path.join(distPath, 'index.html'));
      });
    }
  }

  app.listen(PORT, '0.0.0.0', () => {
    console.log(`[DHHP Server] Server running on http://localhost:${PORT}`);
  });
}

startServer().catch((err) => {
  console.error('Failed to start server:', err);
  process.exit(1);
});
