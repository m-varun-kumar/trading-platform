import http from 'k6/http';
import ws from 'k6/ws';
import { check, sleep, group } from 'k6';
import { Rate, Trend, Counter } from 'k6/metrics';

// ─── Custom Metrics ───────────────────────────────────────────────────────────
const orderPlacementRate = new Rate('order_placement_success');
const orderPlacementDuration = new Trend('order_placement_duration', true);
const marketDataDuration = new Trend('market_data_duration', true);
const wsMessagesSent = new Counter('websocket_messages_sent');
const wsMessagesReceived = new Counter('websocket_messages_received');

// ─── Load Profile ─────────────────────────────────────────────────────────────
export const options = {
  scenarios: {
    // Gradual ramp up
    ramp_up: {
      executor: 'ramping-vus',
      startVUs: 0,
      stages: [
        { duration: '2m', target: 100 },   // Warm-up
        { duration: '5m', target: 500 },   // Normal load
        { duration: '3m', target: 1000 },  // High load
        { duration: '2m', target: 2000 },  // Peak load
        { duration: '3m', target: 500 },   // Scale down
        { duration: '2m', target: 0 },     // Cool down
      ],
      gracefulRampDown: '30s',
    },
    // Constant market data consumers
    market_data_stream: {
      executor: 'constant-vus',
      vus: 200,
      duration: '17m',
      startTime: '0s',
      exec: 'marketDataTest',
    },
    // WebSocket connections
    websocket_connections: {
      executor: 'constant-vus',
      vus: 50,
      duration: '17m',
      exec: 'websocketTest',
    },
  },
  thresholds: {
    http_req_duration: ['p(95)<250', 'p(99)<500'],   // 95th percentile < 250ms
    http_req_failed: ['rate<0.01'],                   // Error rate < 1%
    order_placement_success: ['rate>0.99'],           // 99% order success
    order_placement_duration: ['p(95)<200'],          // Order P95 < 200ms
    market_data_duration: ['p(95)<100'],              // Market data P95 < 100ms
    websocket_messages_sent: ['count>1000'],
  },
};

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8080';

// ─── Setup: Get auth token ────────────────────────────────────────────────────
export function setup() {
  const loginRes = http.post(`${BASE_URL}/api/v1/auth/login`,
    JSON.stringify({ username: `loadtest_user_${Date.now()}`, password: 'test1234' }),
    { headers: { 'Content-Type': 'application/json' } }
  );
  check(loginRes, { 'login successful': r => r.status === 200 });
  const token = loginRes.json('token');
  return { token };
}

// ─── Default scenario: Order placement ───────────────────────────────────────
export default function (data) {
  const headers = {
    'Content-Type': 'application/json',
    'Authorization': `Bearer ${data.token}`,
  };

  const symbols = ['RELIANCE', 'TCS', 'INFY', 'HDFC', 'WIPRO', 'ICICIBANK', 'SBIN'];
  const symbol = symbols[Math.floor(Math.random() * symbols.length)];

  group('Order Management', () => {
    // Place order
    const orderPayload = {
      symbol: symbol,
      orderType: Math.random() > 0.3 ? 'LIMIT' : 'MARKET',
      side: Math.random() > 0.5 ? 'BUY' : 'SELL',
      quantity: (Math.floor(Math.random() * 100) + 1).toString(),
      price: (Math.floor(Math.random() * 1000) + 1000).toString(),
    };

    const startTime = Date.now();
    const placeRes = http.post(
      `${BASE_URL}/api/v1/trading/orders`,
      JSON.stringify(orderPayload),
      { headers, tags: { endpoint: 'place_order' } }
    );
    orderPlacementDuration.add(Date.now() - startTime);

    const success = check(placeRes, {
      'order placed: status 200': r => r.status === 200,
      'order has id': r => r.json('id') !== null,
      'order is pending': r => r.json('status') === 'PENDING',
    });
    orderPlacementRate.add(success);

    sleep(0.5);

    // Get my orders
    group('Get Orders', () => {
      const ordersRes = http.get(`${BASE_URL}/api/v1/trading/orders`, { headers });
      check(ordersRes, {
        'get orders: status 200': r => r.status === 200,
      });
    });

    // Get market snapshot
    group('Market Snapshot', () => {
      const marketStart = Date.now();
      const marketRes = http.get(`${BASE_URL}/api/v1/trading/market/${symbol}`, { headers });
      marketDataDuration.add(Date.now() - marketStart);
      check(marketRes, {
        'market data: status 200': r => r.status === 200,
        'has lastPrice': r => r.json('lastPrice') !== null,
      });
    });
  });

  sleep(1);
}

// ─── Market data streaming ────────────────────────────────────────────────────
export function marketDataTest() {
  const symbol = 'RELIANCE';
  const start = Date.now();
  const res = http.get(`${BASE_URL}/api/v1/trading/market/${symbol}`);
  marketDataDuration.add(Date.now() - start);
  check(res, { 'market data ok': r => r.status === 200 });
  sleep(0.1); // 10 requests/second per VU
}

// ─── WebSocket stress test ────────────────────────────────────────────────────
export function websocketTest() {
  const wsUrl = `ws://localhost:8081/ws/trading`;

  const res = ws.connect(wsUrl, {}, function (socket) {
    socket.on('open', function () {
      // Subscribe to market data
      const subscribeMsg = JSON.stringify({
        type: 'SUBSCRIBE_MARKET',
        data: { symbol: 'TCS' }
      });
      socket.send(subscribeMsg);
      wsMessagesSent.add(1);
    });

    socket.on('message', function (data) {
      wsMessagesReceived.add(1);
      const msg = JSON.parse(data);
      check(msg, {
        'ws message has type': m => m.type !== undefined,
      });
    });

    socket.on('error', function (e) {
      console.error('WS error:', e.error());
    });

    // Keep connection alive for 30s
    socket.setTimeout(function () {
      socket.close();
    }, 30000);
  });

  check(res, { 'WS connected': r => r && r.status === 101 });
  sleep(1);
}

// ─── Teardown ─────────────────────────────────────────────────────────────────
export function teardown(data) {
  console.log('Load test completed. Token used:', data.token ? 'Yes' : 'No');
}
