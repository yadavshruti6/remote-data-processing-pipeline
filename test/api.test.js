const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const app = require('../api/app');

describe('Ingestion API Endpoints', () => {
  it('GET /health should return 200 and system metadata', async () => {
    // Invoke app directly via mock request/response simulation
    const res = await simulateRequest(app, 'GET', '/health');
    assert.equal(res.statusCode, 200);
    const body = JSON.parse(res.body);
    assert.equal(body.status, 'ok');
    assert.equal(body.service, 'RemoteWard Ingestion API');
  });

  it('POST /api/v1/upload without file should return 400 Bad Request', async () => {
    const res = await simulateRequest(app, 'POST', '/api/v1/upload');
    assert.equal(res.statusCode, 400);
    const body = JSON.parse(res.body);
    assert.equal(body.success, false);
    assert.equal(body.error, 'BadRequest');
  });
});

/**
 * Lightweight in-memory request simulator for Express without external HTTP listener
 */
function simulateRequest(app, method, url, headers = {}, body = null) {
  return new Promise((resolve) => {
    const req = {
      method,
      url,
      headers: { host: 'localhost', ...headers },
      socket: { remoteAddress: '127.0.0.1' },
      body,
      query: {},
      params: {},
    };

    let statusCode = 200;
    const responseHeaders = {};
    let responseBody = '';

    const res = {
      status(code) {
        statusCode = code;
        return this;
      },
      setHeader(k, v) {
        responseHeaders[k.toLowerCase()] = v;
      },
      json(data) {
        responseBody = JSON.stringify(data);
        resolve({ statusCode, headers: responseHeaders, body: responseBody });
      },
      send(data) {
        responseBody = typeof data === 'string' ? data : JSON.stringify(data);
        resolve({ statusCode, headers: responseHeaders, body: responseBody });
      }
    };

    app.handle(req, res);
  });
}

