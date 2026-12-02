// Left foot key: HARDWARE_API_KEY
// Right foot key: RIGHT_HARDWARE_API_KEY
// Both feet save data to HARDWARE_USER_ID.
// Readings are raw values, not calibrated percentages.

const path = require("path");
const crypto = require("crypto");

require("dotenv").config({
  path: path.join(__dirname, ".env"),
});

const express = require("express");
const sqlite3 = require("sqlite3").verbose();
const cors = require("cors");
const bcrypt = require("bcryptjs");
const jwt = require("jsonwebtoken");

const app = express();

const PORT = Number(process.env.PORT || 5050);
const JWT_SECRET = process.env.JWT_SECRET;
const APP_TIMEZONE = process.env.APP_TIMEZONE || "Asia/Kolkata";

const HARDWARE_API_KEY = process.env.HARDWARE_API_KEY || "";
const RIGHT_HARDWARE_API_KEY =
  process.env.RIGHT_HARDWARE_API_KEY || "";

if (
  RIGHT_HARDWARE_API_KEY &&
  (
    RIGHT_HARDWARE_API_KEY.length < 32 ||
    RIGHT_HARDWARE_API_KEY === HARDWARE_API_KEY
  )
) {
  console.error(
    "RIGHT_HARDWARE_API_KEY must have at least 32 characters " +
    "and differ from HARDWARE_API_KEY"
  );
  process.exit(1);
}

const HARDWARE_USER_ID = Number(process.env.HARDWARE_USER_ID);

if (
  (HARDWARE_API_KEY || process.env.HARDWARE_USER_ID) &&
  (
    HARDWARE_API_KEY.length < 32 ||
    !Number.isSafeInteger(HARDWARE_USER_ID) ||
    HARDWARE_USER_ID <= 0
  )
) {
  console.error(
    "Set HARDWARE_API_KEY (at least 32 characters) and " +
    "HARDWARE_USER_ID (positive integer) together"
  );
  process.exit(1);
}

if (!JWT_SECRET) {
  console.error("JWT_SECRET is missing");
  process.exit(1);
}

const dayFormatter = new Intl.DateTimeFormat("en-CA", {
  timeZone: APP_TIMEZONE,
  year: "numeric",
  month: "2-digit",
  day: "2-digit",
});

function today() {
  const parts = Object.fromEntries(
    dayFormatter
      .formatToParts(new Date())
      .map((part) => [part.type, part.value])
  );

  return `${parts.year}-${parts.month}-${parts.day}`;
}

app.use(cors());
app.use(express.json({ limit: "32kb" }));

const db = new sqlite3.Database(
  process.env.DB_PATH || path.join(__dirname, "stride.db")
);

db.configure("busyTimeout", 5000);

// ==========================================
// DATABASE HELPERS
// ==========================================

const run = (sql, params = []) =>
  new Promise((resolve, reject) => {
    db.run(sql, params, function (err) {
      if (err) {
        reject(err);
      } else {
        resolve({
          lastID: this.lastID,
          changes: this.changes,
        });
      }
    });
  });

const get = (sql, params = []) =>
  new Promise((resolve, reject) => {
    db.get(sql, params, (err, row) => {
      if (err) reject(err);
      else resolve(row);
    });
  });

const all = (sql, params = []) =>
  new Promise((resolve, reject) => {
    db.all(sql, params, (err, rows) => {
      if (err) reject(err);
      else resolve(rows);
    });
  });

let databaseQueue = Promise.resolve();

function withDatabase(task) {
  const result = databaseQueue.then(task);
  databaseQueue = result.catch(() => {});
  return result;
}

async function transaction(task) {
  await run("BEGIN IMMEDIATE");

  try {
    const result = await task();
    await run("COMMIT");
    return result;
  } catch (err) {
    await run("ROLLBACK").catch(() => {});
    throw err;
  }
}

function fail(status, message) {
  const err = new Error(message);
  err.status = status;
  throw err;
}

const route = (handler) => (req, res, next) => {
  Promise.resolve()
    .then(() => handler(req, res))
    .catch(next);
};

// ==========================================
// DATABASE INITIALIZATION
// ==========================================

async function initializeDatabase() {
  await run(`
    CREATE TABLE IF NOT EXISTS users (
      user_id INTEGER PRIMARY KEY AUTOINCREMENT,
      name TEXT,
      email TEXT,
      age INTEGER,
      height_cm REAL,
      weight_kg REAL,
      password_hash TEXT
    )
  `);

  const userColumns = await all("PRAGMA table_info(users)");

  if (!userColumns.some((column) => column.name === "user_id")) {
    throw new Error(
      "Expected users.user_id. Restore the database matching your supplied schema."
    );
  }

  if (
    !userColumns.some(
      (column) => column.name === "password_hash"
    )
  ) {
    await run(
      "ALTER TABLE users ADD COLUMN password_hash TEXT"
    );
  }

  const duplicate = await get(`
    SELECT 1
    FROM users
    WHERE email IS NOT NULL
    GROUP BY lower(trim(email))
    HAVING count(*) > 1
    LIMIT 1
  `);

  if (duplicate) {
    throw new Error(
      "Duplicate email accounts exist. Resolve them before restarting; " +
      "no accounts were deleted."
    );
  }

  await run(`
    CREATE UNIQUE INDEX IF NOT EXISTS stride_users_email_unique
    ON users(lower(trim(email)))
  `);

  await run(`
    CREATE TABLE IF NOT EXISTS sensor_data (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      user_id INTEGER,
      left_pressure REAL,
      right_pressure REAL,
      timestamp DATETIME DEFAULT CURRENT_TIMESTAMP
    )
  `);

  const sensorColumns = await all(
    "PRAGMA table_info(sensor_data)"
  );

  if (
    !sensorColumns.some(
      (column) => column.name === "sensors_json"
    )
  ) {
    await run(
      "ALTER TABLE sensor_data ADD COLUMN sensors_json TEXT"
    );
  }

  await run(`
    CREATE TABLE IF NOT EXISTS daily_activity (
      activity_id INTEGER PRIMARY KEY AUTOINCREMENT,
      user_id INTEGER,
      activity_date TEXT,
      steps INTEGER DEFAULT 0,
      distance_km REAL DEFAULT 0,
      calories_kcal REAL DEFAULT 0,
      active_minutes INTEGER DEFAULT 0
    )
  `);

  const activityColumns = await all(
    "PRAGMA table_info(daily_activity)"
  );

  if (
    !activityColumns.some(
      (column) => column.name === "activity_id"
    ) ||
    !activityColumns.some(
      (column) => column.name === "activity_date"
    )
  ) {
    throw new Error(
      "daily_activity does not match your supplied database schema. " +
      "Keep your database backup and share this error."
    );
  }

  await run(`
    CREATE INDEX IF NOT EXISTS stride_activity_user_date
    ON daily_activity(user_id, activity_date)
  `);

  await run(`
    CREATE INDEX IF NOT EXISTS stride_pressure_user_id
    ON sensor_data(user_id, id)
  `);

  await run(`
    CREATE TABLE IF NOT EXISTS sensor_packets (
      user_id INTEGER NOT NULL,
      sample_id TEXT NOT NULL,
      payload TEXT NOT NULL,
      PRIMARY KEY(user_id, sample_id)
    )
  `);
}

// ==========================================
// USER AUTHENTICATION
// ==========================================

function generateToken(user) {
  return jwt.sign(
    {
      id: user.id,
      email: user.email,
    },
    JWT_SECRET,
    {
      algorithm: "HS256",
      expiresIn: "7d",
    }
  );
}

function authenticateToken(req, res, next) {
  const match = /^Bearer\s+(\S+)$/i.exec(
    req.headers.authorization || ""
  );

  if (!match) {
    return res.status(401).json({
      error: "Authentication token required",
    });
  }

  try {
    const decoded = jwt.verify(match[1], JWT_SECRET, {
      algorithms: ["HS256"],
    });

    if (
      !decoded ||
      !Number.isSafeInteger(decoded.id) ||
      decoded.id <= 0 ||
      typeof decoded.email !== "string"
    ) {
      throw new Error("Invalid token payload");
    }

    req.user = decoded;
    next();
  } catch {
    res.status(401).json({
      error: "Invalid or expired token",
    });
  }
}

// ==========================================
// FOOT-SPECIFIC HARDWARE AUTHENTICATION
// ==========================================

function authenticateUpload(req, res, next) {
  const suppliedKey = req.headers["x-api-key"];

  // User JWT uploads remain supported.
  if (suppliedKey === undefined) {
    return authenticateToken(req, res, next);
  }

  const foot = req.params.foot;

  if (foot !== "left" && foot !== "right") {
    return res.status(400).json({
      error:
        "Hardware uploads must use /sensor/left or /sensor/right",
    });
  }

  const expectedKey =
    foot === "left"
      ? HARDWARE_API_KEY
      : RIGHT_HARDWARE_API_KEY;

  if (!expectedKey) {
    return res.status(503).json({
      error: `${foot}-foot hardware API key is not configured`,
    });
  }

  if (typeof suppliedKey !== "string" || !suppliedKey) {
    return res.status(401).json({
      error: "Invalid hardware API key",
    });
  }

  const suppliedHash = crypto
    .createHash("sha256")
    .update(suppliedKey)
    .digest();

  const expectedHash = crypto
    .createHash("sha256")
    .update(expectedKey)
    .digest();

  if (!crypto.timingSafeEqual(suppliedHash, expectedHash)) {
    return res.status(401).json({
      error: `Invalid API key for ${foot} foot`,
    });
  }

  req.user = {
    id: HARDWARE_USER_ID,
  };

  next();
}

// ==========================================
// ROOT
// ==========================================

app.get("/", (req, res) => {
  res.send("Stride Backend Running");
});

// ==========================================
// REGISTRATION
// ==========================================

app.post("/auth/register", route(async (req, res) => {
  const { name, email, password } = req.body || {};

  if (
    typeof name !== "string" ||
    name.trim().length < 2 ||
    name.length > 200
  ) {
    fail(400, "Name must contain 2 to 200 characters");
  }

  if (
    typeof email !== "string" ||
    email.length > 254 ||
    !/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(email.trim())
  ) {
    fail(400, "Please enter a valid email address");
  }

  if (
    typeof password !== "string" ||
    password.length < 8 ||
    Buffer.byteLength(password, "utf8") > 72
  ) {
    fail(
      400,
      "Password must contain at least 8 characters and at most 72 UTF-8 bytes"
    );
  }

  const cleanEmail = email.trim().toLowerCase();
  const passwordHash = await bcrypt.hash(password, 12);

  const user = await withDatabase(async () => {
    try {
      const result = await run(
        `INSERT INTO users(name, email, password_hash)
         VALUES (?, ?, ?)`,
        [name.trim(), cleanEmail, passwordHash]
      );

      return {
        id: result.lastID,
        name: name.trim(),
        email: cleanEmail,
      };
    } catch (err) {
      if (err.code === "SQLITE_CONSTRAINT") {
        fail(409, "An account with this email already exists");
      }

      throw err;
    }
  });

  res.status(201).json({
    message: "Account created successfully",
    user,
    token: generateToken(user),
  });
}));

// ==========================================
// LOGIN
// ==========================================

app.post("/auth/login", route(async (req, res) => {
  const { email, password } = req.body || {};

  if (
    typeof email !== "string" ||
    typeof password !== "string" ||
    !email.trim() ||
    !password ||
    Buffer.byteLength(password, "utf8") > 72
  ) {
    fail(400, "Valid email and password are required");
  }

  const user = await withDatabase(() => get(
    `SELECT user_id AS id, name, email, password_hash
     FROM users
     WHERE lower(trim(email)) = ?`,
    [email.trim().toLowerCase()]
  ));

  if (
    !user ||
    !user.password_hash ||
    !(await bcrypt.compare(password, user.password_hash))
  ) {
    fail(401, "Invalid email or password");
  }

  const safeUser = {
    id: user.id,
    name: user.name,
    email: user.email,
  };

  res.json({
    message: "Login successful",
    user: safeUser,
    token: generateToken(safeUser),
  });
}));

// ==========================================
// PROFILE
// ==========================================

app.get(
  "/profile",
  authenticateToken,
  route(async (req, res) => {
    const user = await withDatabase(() => get(
      `SELECT user_id AS id, name, email, age,
              height_cm AS height,
              weight_kg AS weight
       FROM users
       WHERE user_id = ?`,
      [req.user.id]
    ));

    if (!user) {
      fail(401, "User account no longer exists");
    }

    res.set("Cache-Control", "no-store").json(user);
  })
);

// ==========================================
// SENSOR VALIDATION
// ==========================================

const SENSOR_FIELDS = [
  "piezo1",
  "piezo2",
  "piezo3",
  "piezo4",
  "piezo5",
  "force1",
  "force2",
  "force3",
  "force4",
];

function sensorValues(body) {
  if (!SENSOR_FIELDS.some((key) => body[key] !== undefined)) {
    return null;
  }

  const sensors = {};

  for (const key of SENSOR_FIELDS) {
    const value = body[key];

    if (
      typeof value !== "number" ||
      !Number.isFinite(value) ||
      value < 0
    ) {
      fail(
        400,
        `${key} must be a nonnegative JSON number; send all nine sensors together`
      );
    }

    sensors[key] = value;
  }

  return sensors;
}

function pressure(value) {
  if (
    typeof value !== "number" ||
    !Number.isFinite(value) ||
    value < 0
  ) {
    fail(400, "Pressure must be a nonnegative JSON number");
  }

  return value;
}

function validateFoot(req) {
  if (!["left", "right"].includes(req.params.foot)) {
    fail(400, "Foot must be left or right");
  }

  return req.params.foot;
}

// ==========================================
// SAVE SENSOR READINGS
// ==========================================

async function storeReading(
  req,
  res,
  leftPressure,
  rightPressure,
  sensors = null
) {
  const body = req.body || {};

  if (
    body.user_id !== undefined &&
    Number(body.user_id) !== req.user.id
  ) {
    fail(403, "You cannot upload readings for another user");
  }

  const steps =
    body.steps === undefined ? 0 : body.steps;

  if (!Number.isSafeInteger(steps) || steps < 0) {
    fail(
      400,
      "steps must be a nonnegative integer of NEW steps"
    );
  }

  const sampleId = body.sample_id;

  if (
    sampleId !== undefined &&
    (
      typeof sampleId !== "string" ||
      !sampleId.trim() ||
      sampleId.length > 128
    )
  ) {
    fail(
      400,
      "sample_id must be a nonempty string up to 128 characters"
    );
  }

  const packet = [
    leftPressure,
    rightPressure,
    steps,
  ];

  if (sensors) {
    packet.push(sensors);
  }

  const payload = JSON.stringify(packet);

  const duplicate = await withDatabase(() =>
    transaction(async () => {
      const user = await get(
        "SELECT user_id FROM users WHERE user_id = ?",
        [req.user.id]
      );

      if (!user) {
        fail(401, "User account no longer exists");
      }

      if (sampleId !== undefined) {
        const existing = await get(
          `SELECT payload
           FROM sensor_packets
           WHERE user_id = ? AND sample_id = ?`,
          [req.user.id, sampleId]
        );

        if (existing) {
          if (existing.payload !== payload) {
            fail(
              409,
              "sample_id was already used for a different reading"
            );
          }

          return true;
        }

        await run(
          `INSERT INTO sensor_packets(
             user_id, sample_id, payload
           ) VALUES (?, ?, ?)`,
          [req.user.id, sampleId, payload]
        );
      }

      await run(
        `INSERT INTO sensor_data(
           user_id,
           left_pressure,
           right_pressure,
           sensors_json
         ) VALUES (?, ?, ?, ?)`,
        [
          req.user.id,
          leftPressure,
          rightPressure,
          sensors ? JSON.stringify(sensors) : null,
        ]
      );

      const date = today();

      const activity = await get(
        `SELECT activity_id
         FROM daily_activity
         WHERE user_id = ? AND activity_date = ?
         ORDER BY activity_id
         LIMIT 1`,
        [req.user.id, date]
      );

      if (activity) {
        await run(
          `UPDATE daily_activity
           SET steps = COALESCE(steps, 0) + ?
           WHERE activity_id = ?`,
          [steps, activity.activity_id]
        );
      } else {
        await run(
          `INSERT INTO daily_activity(
             user_id, activity_date, steps
           ) VALUES (?, ?, ?)`,
          [req.user.id, date, steps]
        );
      }

      return false;
    })
  );

  res.status(duplicate ? 200 : 201).json({
    message:
      duplicate
        ? "Sample already stored"
        : "Data stored successfully",
    duplicate,
  });
}

// ==========================================
// UPLOAD ROUTES
// ==========================================

// Combined uploads require a user Bearer token.
// Hardware keys must use /sensor/left or /sensor/right.
app.post(
  "/sensor",
  authenticateUpload,
  route(async (req, res) => {
    const body = req.body || {};

    if (
      SENSOR_FIELDS.some(
        (key) => body[key] !== undefined
      )
    ) {
      fail(
        400,
        "Use /sensor/left or /sensor/right for individual sensor values"
      );
    }

    await storeReading(
      req,
      res,
      pressure(body.left_pressure),
      pressure(body.right_pressure)
    );
  })
);

app.post(
  "/sensor/:foot",
  authenticateUpload,
  route(async (req, res) => {
    const foot = validateFoot(req);
    const body = req.body || {};
    const sensors = sensorValues(body);

    // Raw force sum is not calibrated pressure.
    const reading = pressure(
      body.pressure === undefined && sensors
        ? sensors.force1 +
          sensors.force2 +
          sensors.force3 +
          sensors.force4
        : body.pressure
    );

    await storeReading(
      req,
      res,
      foot === "left" ? reading : null,
      foot === "right" ? reading : null,
      sensors
    );
  })
);

// ==========================================
// LATEST READINGS FOR APP / WEBSITE
// ==========================================

app.get(
  "/sensor/:foot/latest",
  authenticateToken,
  route(async (req, res) => {
    const foot = validateFoot(req);

    const column =
      foot === "left"
        ? "left_pressure"
        : "right_pressure";

    const row = await withDatabase(() => get(
      `SELECT id,
              ${column} AS pressure,
              timestamp,
              sensors_json
       FROM sensor_data
       WHERE user_id = ? AND ${column} IS NOT NULL
       ORDER BY id DESC
       LIMIT 1`,
      [req.user.id]
    ));

    res.set("Cache-Control", "no-store");

    const sensors =
      row && row.sensors_json
        ? JSON.parse(row.sensors_json)
        : null;

    res.json({
      foot,
      reading: row
        ? {
            id: row.id,
            pressure: row.pressure,
            timestamp:
              row.timestamp.replace(" ", "T") + "Z",
            ...Object.fromEntries(
              SENSOR_FIELDS.map((key) => [
                key,
                sensors ? sensors[key] : null,
              ])
            ),
          }
        : null,
    });
  })
);

// ==========================================
// ACTIVITY ROUTES
// ==========================================

app.get(
  "/steps/daily",
  authenticateToken,
  route(async (req, res) => {
    const row = await withDatabase(() => get(
      `SELECT COALESCE(SUM(steps), 0) AS total_steps
       FROM daily_activity
       WHERE user_id = ? AND activity_date = ?`,
      [req.user.id, today()]
    ));

    res.json(row);
  })
);

for (const [endpoint, days] of [
  ["weekly", 7],
  ["monthly", 30],
  ["daily-chart", 1],
]) {
  app.get(
    `/steps/${endpoint}`,
    authenticateToken,
    route(async (req, res) => {
      const rows = await withDatabase(() => all(
        `SELECT activity_date AS date,
                COALESCE(SUM(steps), 0) AS total_steps
         FROM daily_activity
         WHERE user_id = ?
           AND activity_date BETWEEN date(?, ?) AND ?
         GROUP BY activity_date
         ORDER BY activity_date`,
        [
          req.user.id,
          today(),
          `-${days - 1} days`,
          today(),
        ]
      ));

      res.json(rows);
    })
  );
}

app.get(
  "/pressure/weekly",
  authenticateToken,
  route(async (req, res) => {
    const rows = await withDatabase(() => all(
      `SELECT date(
                timestamp,
                '+5 hours',
                '+30 minutes'
              ) AS date,
              AVG(left_pressure) AS avg_pressure
       FROM sensor_data
       WHERE user_id = ?
         AND left_pressure IS NOT NULL
         AND date(timestamp, '+5 hours', '+30 minutes')
             BETWEEN date(?, '-6 days') AND ?
       GROUP BY date(
         timestamp, '+5 hours', '+30 minutes'
       )
       ORDER BY date`,
      [req.user.id, today(), today()]
    ));

    res.json(rows);
  })
);

app.get(
  "/dashboard/:userId",
  authenticateToken,
  route(async (req, res) => {
    const userId = Number(req.params.userId);

    if (
      !Number.isSafeInteger(userId) ||
      userId <= 0
    ) {
      fail(400, "Invalid user ID");
    }

    if (userId !== req.user.id) {
      fail(
        403,
        "You cannot access another user's dashboard"
      );
    }

    const date = today();

    const row = await withDatabase(() => get(
      `SELECT
         COALESCE(SUM(steps), 0) AS steps,
         COALESCE(SUM(distance_km), 0) AS distance_km,
         COALESCE(SUM(calories_kcal), 0) AS calories_kcal,
         COALESCE(SUM(active_minutes), 0) AS active_minutes
       FROM daily_activity
       WHERE user_id = ? AND activity_date = ?`,
      [userId, date]
    ));

    res.json({
      ...row,
      activity_date: date,
      timezone: APP_TIMEZONE,
    });
  })
);

// ==========================================
// ERROR HANDLING
// ==========================================

app.use((err, req, res, next) => {
  if (res.headersSent) {
    return next(err);
  }

  const status =
    err.status >= 400 && err.status < 500
      ? err.status
      : 500;

  if (status === 500) {
    console.error("Request failed:", err.message);
  }

  res.status(status).json({
    error:
      status === 500
        ? "Database or server error"
        : err.message,
  });
});

// ==========================================
// START SERVER
// ==========================================

async function start() {
  await initializeDatabase();

  if (HARDWARE_API_KEY) {
    const owner = await get(
      "SELECT user_id FROM users WHERE user_id = ?",
      [HARDWARE_USER_ID]
    );

    if (!owner) {
      throw new Error(
        "HARDWARE_USER_ID does not refer to an existing user account"
      );
    }
  }

  const server = app.listen(PORT, () => {
    console.log(
      `Stride Backend running on port ${PORT}`
    );

    console.log(
      `Connected to SQLite. Activity timezone: ${APP_TIMEZONE}`
    );

    if (HARDWARE_API_KEY) {
      console.log(
        "Left-foot hardware API key uploads enabled"
      );
    }

    if (RIGHT_HARDWARE_API_KEY) {
      console.log(
        "Right-foot hardware API key uploads enabled"
      );
    }
  });

  server.on("error", (err) => {
    console.error(
      "Server failed to start:",
      err.message
    );

    db.close(() => process.exit(1));
  });
}

if (require.main === module) {
  start().catch((err) => {
    console.error(
      "Startup failed:",
      err.message
    );

    db.close(() => process.exit(1));
  });
}

module.exports = {
  app,
  db,
  initializeDatabase,
  withDatabase,
};
