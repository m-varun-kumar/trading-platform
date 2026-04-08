// MongoDB initialization script
// Creates collections, indexes and seed data for the trading platform

db = db.getSiblingDB('tradingdb');

// ── Create collections ──────────────────────────────────────────────────────
db.createCollection('orders');
db.createCollection('trades');
db.createCollection('trading_events');
db.createCollection('portfolios');
db.createCollection('market_data');

// ── Orders indexes ──────────────────────────────────────────────────────────
db.orders.createIndex({ userId: 1 });
db.orders.createIndex({ symbol: 1, status: 1 });
db.orders.createIndex({ userId: 1, createdAt: -1 });
db.orders.createIndex({ symbol: 1, createdAt: -1 });
db.orders.createIndex({ status: 1, expiresAt: 1 });
db.orders.createIndex({ clientOrderId: 1 }, { sparse: true });

// ── Trades indexes ──────────────────────────────────────────────────────────
db.trades.createIndex({ symbol: 1 });
db.trades.createIndex({ symbol: 1, executedAt: -1 });
db.trades.createIndex({ buyUserId: 1, executedAt: -1 });
db.trades.createIndex({ sellUserId: 1, executedAt: -1 });
db.trades.createIndex({ buyOrderId: 1 });
db.trades.createIndex({ sellOrderId: 1 });

// ── Trading events indexes ──────────────────────────────────────────────────
db.trading_events.createIndex({ aggregateId: 1, timestamp: 1 });
db.trading_events.createIndex({ eventType: 1, symbol: 1, timestamp: -1 });
db.trading_events.createIndex({ userId: 1, timestamp: -1 });

// ── Portfolios indexes ──────────────────────────────────────────────────────
db.portfolios.createIndex({ userId: 1 }, { unique: true });

// ── Market data indexes ─────────────────────────────────────────────────────
db.market_data.createIndex({ symbol: 1, timestamp: -1 });
db.market_data.createIndex(
    { timestamp: 1 },
    { expireAfterSeconds: 86400 }  // TTL: auto-delete after 24 hours
);

print('MongoDB initialization complete: collections and indexes created.');
