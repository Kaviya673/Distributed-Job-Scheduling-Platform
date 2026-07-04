const bcrypt = require('bcryptjs');
const jwt = require('jsonwebtoken');
const { randomUUID } = require('crypto');
const db = require('./db');

const JWT_SECRET = process.env.JWT_SECRET || 'dev-secret-change-in-production';

function register(email, password, orgName) {
  const existing = db.prepare('SELECT id FROM users WHERE email = ?').get(email);
  if (existing) throw Object.assign(new Error('Email already registered'), { status: 409 });

  const userId = randomUUID();
  const orgId = randomUUID();
  const hash = bcrypt.hashSync(password, 10);

  db.prepare('INSERT INTO users (id, email, password_hash) VALUES (?,?,?)').run(userId, email, hash);
  db.prepare('INSERT INTO organizations (id, name) VALUES (?,?)').run(orgId, orgName || `${email}'s org`);
  db.prepare('INSERT INTO org_members (org_id, user_id, role) VALUES (?,?,?)').run(orgId, userId, 'admin');

  return { userId, orgId };
}

function login(email, password) {
  const user = db.prepare('SELECT * FROM users WHERE email = ?').get(email);
  if (!user || !bcrypt.compareSync(password, user.password_hash)) {
    throw Object.assign(new Error('Invalid credentials'), { status: 401 });
  }
  const token = jwt.sign({ userId: user.id, email: user.email }, JWT_SECRET, { expiresIn: '24h' });
  return token;
}

function authMiddleware(req, res, next) {
  const header = req.headers.authorization;
  if (!header?.startsWith('Bearer ')) {
    return res.status(401).json({ error: 'Missing or invalid Authorization header' });
  }
  try {
    const payload = jwt.verify(header.slice(7), JWT_SECRET);
    req.user = payload;
    next();
  } catch {
    res.status(401).json({ error: 'Invalid or expired token' });
  }
}

/** RBAC: require the user to have one of `roles` within the org that owns `orgId`. */
function requireRole(orgId, userId, roles) {
  const member = db.prepare('SELECT role FROM org_members WHERE org_id = ? AND user_id = ?').get(orgId, userId);
  if (!member || !roles.includes(member.role)) {
    throw Object.assign(new Error('Insufficient permissions'), { status: 403 });
  }
}

module.exports = { register, login, authMiddleware, requireRole };
