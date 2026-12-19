import { describe, expect, it } from 'vitest';
import { buildHeaders, buildUrl, parseSSELine } from './api';

describe('dashboard api helpers', () => {
  it('builds URLs with query parameters cleanly', () => {
    expect(buildUrl('http://127.0.0.1:8080/', '/v1/deployments', { limit: 20, empty: '' })).toBe(
      'http://127.0.0.1:8080/v1/deployments?limit=20',
    );
    expect(buildUrl('', '/v1/me')).toBe('/v1/me');
  });

  it('builds auth and content-type headers only when needed', () => {
    expect(buildHeaders('nbk_123', false)).toEqual({
      Accept: 'application/json',
      Authorization: 'Bearer nbk_123',
    });
    expect(buildHeaders('', true)).toEqual({
      Accept: 'application/json',
      'Content-Type': 'application/json',
    });
  });

  it('parses SSE data lines and ignores comments/blanks', () => {
    expect(parseSSELine('')).toBeNull();
    expect(parseSSELine(': keep-alive')).toBeNull();
    expect(parseSSELine('data: {"text":"hi"}')).toBe('{"text":"hi"}');
    expect(parseSSELine('data: [DONE]')).toBe('[DONE]');
  });
});
