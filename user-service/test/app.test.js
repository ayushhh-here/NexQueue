const { describe, it, beforeEach } = require("node:test");
const assert = require("node:assert/strict");
const { createApp, parseLimit, basicAuth } = require("../app");

function createMockQueue(initialJobs = []) {
  const jobs = new Map();
  let paused = false;
  let seq = 1;
  let pingError = null;

  for (const job of initialJobs) {
    jobs.set(job.id, job);
  }

  return {
    setPaused(val) {
      paused = val;
    },
    setPingError(err) {
      pingError = err;
    },
    client: Promise.resolve({
      async ping() {
        if (pingError) throw pingError;
        return "PONG";
      },
    }),
    async getWaitingCount() {
      let count = 0;
      for (const job of jobs.values()) {
        if ((await job.getState()) === "waiting") count += 1;
      }
      return count;
    },
    async getJob(jobId) {
      return jobs.get(String(jobId)) || null;
    },
    async add(_name, data, opts = {}) {
      const id = opts.jobId ? String(opts.jobId) : String(seq++);
      const job = {
        id,
        data,
        timestamp: Date.now(),
        returnvalue: null,
        failedReason: null,
        _state: "waiting",
        async getState() {
          return this._state;
        },
        async remove() {
          jobs.delete(id);
        },
      };
      jobs.set(id, job);
      return job;
    },
    async getJobs(states, start = 0, end = -1) {
      const matched = [];
      for (const job of jobs.values()) {
        const state = await job.getState();
        if (states.includes(state)) matched.push(job);
      }
      if (end < 0) return matched.slice(start);
      return matched.slice(start, end + 1);
    },
    async getJobCounts() {
      const counts = { waiting: 0, active: 0, completed: 0, failed: 0, delayed: 0, paused: 0 };
      for (const job of jobs.values()) {
        const state = await job.getState();
        if (counts[state] !== undefined) counts[state] += 1;
      }
      return counts;
    },
    async isPaused() {
      return paused;
    },
    async pause() {
      paused = true;
    },
    async resume() {
      paused = false;
    },
    async clean(_grace, _limit, type) {
      const removed = [];
      for (const [id, job] of jobs.entries()) {
        if ((await job.getState()) === type) {
          jobs.delete(id);
          removed.push(id);
        }
      }
      return removed;
    },
  };
}

async function withServer(app, fn) {
  const server = await new Promise((resolve) => {
    const s = app.listen(0, () => resolve(s));
  });
  const { port } = server.address();
  const baseUrl = `http://127.0.0.1:${port}`;
  try {
    await fn(baseUrl);
  } finally {
    await new Promise((resolve, reject) => server.close((err) => (err ? reject(err) : resolve())));
  }
}

const ADMIN_AUTH = "Basic " + Buffer.from("admin:nexqueue123").toString("base64");

describe("parseLimit helper", () => {
  it("returns defaultLimit when input is missing or invalid", () => {
    assert.equal(parseLimit(undefined, 20, 100), 20);
    assert.equal(parseLimit("abc", 20, 100), 20);
    assert.equal(parseLimit("0", 20, 100), 20);
  });

  it("clamps negative numbers to 1 and huge numbers to maxLimit", () => {
    assert.equal(parseLimit("-5", 20, 100), 1);
    assert.equal(parseLimit("-1", 50, 200), 1);
    assert.equal(parseLimit("500", 20, 100), 100);
    assert.equal(parseLimit("15", 20, 100), 15);
  });
});

describe("basicAuth middleware", () => {
  function mockRes() {
    return {
      statusCode: 200,
      headers: {},
      body: null,
      setHeader(k, v) {
        this.headers[k] = v;
      },
      status(code) {
        this.statusCode = code;
        return this;
      },
      json(payload) {
        this.body = payload;
        return this;
      },
    };
  }

  it("rejects missing or invalid credentials with 401", () => {
    const res1 = mockRes();
    let called = false;
    basicAuth({ headers: {} }, res1, () => {
      called = true;
    });
    assert.equal(called, false);
    assert.equal(res1.statusCode, 401);

    const res2 = mockRes();
    basicAuth(
      { headers: { authorization: "Basic " + Buffer.from("admin:wrong").toString("base64") } },
      res2,
      () => {
        called = true;
      }
    );
    assert.equal(called, false);
    assert.equal(res2.statusCode, 401);
  });

  it("calls next() when valid credentials are provided", () => {
    const res = mockRes();
    let called = false;
    basicAuth({ headers: { authorization: ADMIN_AUTH } }, res, () => {
      called = true;
    });
    assert.equal(called, true);
  });
});

describe("user-service HTTP API", () => {
  let orderQueue;
  let deadLetterQueue;
  let app;

  beforeEach(() => {
    orderQueue = createMockQueue();
    deadLetterQueue = createMockQueue([
      {
        id: "dlq_1",
        data: {
          originalQueue: "order-queue",
          jobId: "order_99",
          failedReason: "timeout",
          attemptsMade: 3,
          failedAt: "2026-12-05T10:00:00.000Z",
          jobData: { orderId: "order_99" },
        },
        async getState() {
          return "waiting";
        },
      },
    ]);

    app = createApp({
      orderQueue,
      verificationQueue: createMockQueue(),
      mailQueue: createMockQueue(),
      deadLetterQueue,
      mountBullBoard: false,
      backlogLimit: 2,
    });
  });

  it("validates POST /order fields and rejects invalid idempotencyKey", async () => {
    await withServer(app, async (baseUrl) => {
      const badUser = await fetch(`${baseUrl}/order`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ userId: "", productName: "Keyboard", price: 100 }),
      });
      assert.equal(badUser.status, 400);

      const badPrice = await fetch(`${baseUrl}/order`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ userId: "user_123", productName: "Keyboard", price: -10 }),
      });
      assert.equal(badPrice.status, 400);

      const badKey = await fetch(`${baseUrl}/order`, {
        method: "POST",
        headers: { "Content-Type": "application/json", "Idempotency-Key": "bad:key" },
        body: JSON.stringify({ userId: "user_123", productName: "Keyboard", price: 100 }),
      });
      assert.equal(badKey.status, 400);
    });
  });

  it("enqueues orders, enforces idempotency before backpressure, and returns 503 when full", async () => {
    await withServer(app, async (baseUrl) => {
      const res1 = await fetch(`${baseUrl}/order`, {
        method: "POST",
        headers: { "Content-Type": "application/json", "Idempotency-Key": "key-1" },
        body: JSON.stringify({ userId: "user_123", productName: "Keyboard", price: 4999 }),
      });
      assert.equal(res1.status, 202);
      const body1 = await res1.json();
      assert.equal(body1.orderId, "order_key-1");

      const res2 = await fetch(`${baseUrl}/order`, {
        method: "POST",
        headers: { "Content-Type": "application/json", "Idempotency-Key": "key-2" },
        body: JSON.stringify({ userId: "user_123", productName: "Mouse", price: 1999 }),
      });
      assert.equal(res2.status, 202);

      // Duplicate retry should still return 409 Conflict even when backlogLimit (2) is reached
      const dupRes = await fetch(`${baseUrl}/order`, {
        method: "POST",
        headers: { "Content-Type": "application/json", "Idempotency-Key": "key-1" },
        body: JSON.stringify({ userId: "user_123", productName: "Keyboard", price: 4999 }),
      });
      assert.equal(dupRes.status, 409);

      // New order beyond backlogLimit (2) should be rejected with 503 Service Unavailable
      const fullRes = await fetch(`${baseUrl}/order`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ userId: "user_123", productName: "Monitor", price: 15000 }),
      });
      assert.equal(fullRes.status, 503);
    });
  });

  it("supports job status lookup, cancellation, and stats", async () => {
    await orderQueue.add("Process Order", { orderId: "order_1", userId: "user_123" }, { jobId: "j1" });

    await withServer(app, async (baseUrl) => {
      const missing = await fetch(`${baseUrl}/order/job/unknown`);
      assert.equal(missing.status, 404);

      const found = await fetch(`${baseUrl}/order/job/j1`);
      assert.equal(found.status, 200);
      const foundBody = await found.json();
      assert.equal(foundBody.state, "waiting");

      const stats = await fetch(`${baseUrl}/stats`);
      assert.equal(stats.status, 200);
      const statsBody = await stats.json();
      assert.equal(statsBody.waiting, 1);
      assert.equal(statsBody.backlogLimit, 2);

      const cancel = await fetch(`${baseUrl}/order/job/j1`, { method: "DELETE" });
      assert.equal(cancel.status, 200);
    });
  });

  it("protects admin pause/resume and DLQ endpoints with Basic Auth", async () => {
    await withServer(app, async (baseUrl) => {
      const unauthPause = await fetch(`${baseUrl}/admin/queue/pause`, { method: "POST" });
      assert.equal(unauthPause.status, 401);

      const pauseRes = await fetch(`${baseUrl}/admin/queue/pause`, {
        method: "POST",
        headers: { Authorization: ADMIN_AUTH },
      });
      assert.equal(pauseRes.status, 200);
      assert.equal((await pauseRes.json()).isPaused, true);

      const resumeRes = await fetch(`${baseUrl}/admin/queue/resume`, {
        method: "POST",
        headers: { Authorization: ADMIN_AUTH },
      });
      assert.equal(resumeRes.status, 200);
      assert.equal((await resumeRes.json()).isPaused, false);

      const unauthDlq = await fetch(`${baseUrl}/admin/dlq`);
      assert.equal(unauthDlq.status, 401);

      const dlqRes = await fetch(`${baseUrl}/admin/dlq`, {
        headers: { Authorization: ADMIN_AUTH },
      });
      assert.equal(dlqRes.status, 200);
      const dlqBody = await dlqRes.json();
      assert.equal(dlqBody.count, 1);
      assert.equal(dlqBody.jobs[0].originalJobId, "order_99");
    });
  });

  it("reports healthy when Redis ping succeeds and 503 when it fails", async () => {
    await withServer(app, async (baseUrl) => {
      const ok = await fetch(`${baseUrl}/health`);
      assert.equal(ok.status, 200);
      assert.equal((await ok.json()).status, "healthy");

      orderQueue.setPingError(new Error("ECONNREFUSED"));
      const fail = await fetch(`${baseUrl}/health`);
      assert.equal(fail.status, 503);
      assert.equal((await fail.json()).status, "unhealthy");
    });
  });
});
