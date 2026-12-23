import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest';
import { getActiveRequests, getHistoricalRequests, getAuthConfig, getAuthStatus, logout, cancelRequest } from '../src/api';
import { mockActiveResponse, mockHistoryResponse } from './mockData';

describe('API Functions', () => {
  beforeEach(() => {
    globalThis.fetch = vi.fn();
  });

  afterEach(() => {
    vi.restoreAllMocks();
  });

  describe('getActiveRequests', () => {
    it('should fetch active requests successfully', async () => {
      (globalThis.fetch as any).mockResolvedValueOnce({
        ok: true,
        json: async () => mockActiveResponse,
      });

      const result = await getActiveRequests();

      expect(globalThis.fetch).toHaveBeenCalledTimes(1);
      expect(result).toEqual(mockActiveResponse);
      expect(result.success).toBe(true);
      expect(result.type).toBe('active');
      expect(result.requests).toHaveLength(1);
    });

    it('should throw error when fetch fails', async () => {
      (globalThis.fetch as any).mockResolvedValueOnce({
        ok: false,
        status: 500,
        statusText: 'Internal Server Error',
      });

      await expect(getActiveRequests()).rejects.toThrow(
        'Error Code: 500\nMessage: Internal Server Error'
      );
    });

    it('should throw error when network fails', async () => {
      (globalThis.fetch as any).mockRejectedValueOnce(new Error('Network error'));

      await expect(getActiveRequests()).rejects.toThrow('Network error');
    });
  });

  describe('getHistoricalRequests', () => {
    it('should fetch historical requests successfully', async () => {
      (globalThis.fetch as any).mockResolvedValueOnce({
        ok: true,
        json: async () => mockHistoryResponse,
      });

      const result = await getHistoricalRequests();

      expect(globalThis.fetch).toHaveBeenCalledTimes(1);
      expect(result).toEqual(mockHistoryResponse);
      expect(result.success).toBe(true);
      expect(result.type).toBe('history');
      expect(result.requests).toHaveLength(2);
    });

    it('should throw error when fetch fails', async () => {
      (globalThis.fetch as any).mockResolvedValueOnce({
        ok: false,
        status: 404,
        statusText: 'Not Found',
      });

      await expect(getHistoricalRequests()).rejects.toThrow(
        'Error Code: 404\nMessage: Not Found'
      );
    });

    it('should handle empty response', async () => {
      (globalThis.fetch as any).mockResolvedValueOnce({
        ok: true,
        json: async () => ({
          success: true,
          type: 'history',
          requests: [],
          version: '1.0.0',
        }),
      });

      const result = await getHistoricalRequests();

      expect(result.requests).toHaveLength(0);
    });
  });

  describe('getAuthConfig', () => {
    it('should return oauth config when fetch succeeds', async () => {
      const mockConfig = {
        oauthEnabled: true,
        providers: [{ registrationId: 'google', name: 'Google' }],
      };

      (globalThis.fetch as any).mockResolvedValueOnce({
        ok: true,
        json: async () => mockConfig,
      });

      const result = await getAuthConfig();

      expect(globalThis.fetch).toHaveBeenCalledWith('/api/v1/auth/providers');
      expect(result.oauthEnabled).toBe(true);
      expect(result.providers).toHaveLength(1);
      expect(result.providers[0].registrationId).toBe('google');
    });

    it('should return disabled config when fetch fails', async () => {
      (globalThis.fetch as any).mockResolvedValueOnce({
        ok: false,
        status: 500,
        statusText: 'Internal Server Error',
      });

      const result = await getAuthConfig();

      expect(result).toEqual({ oauthEnabled: false, providers: [] });
    });

    it('should return disabled config when no providers are configured', async () => {
      (globalThis.fetch as any).mockResolvedValueOnce({
        ok: true,
        json: async () => ({ oauthEnabled: false, providers: [] }),
      });

      const result = await getAuthConfig();

      expect(result.oauthEnabled).toBe(false);
      expect(result.providers).toHaveLength(0);
    });

    it('should return disabled config on network error', async () => {
      (globalThis.fetch as any).mockRejectedValueOnce(new Error('Network error'));

      await expect(getAuthConfig()).rejects.toThrow('Network error');
    });
  });

  describe('getAuthStatus', () => {
    it('should return authenticated status when user is logged in', async () => {
      const mockStatus = {
        authenticated: true,
        email: 'user@example.com',
        admin: false,
      };

      (globalThis.fetch as any).mockResolvedValueOnce({
        ok: true,
        json: async () => mockStatus,
      });

      const result = await getAuthStatus();

      expect(globalThis.fetch).toHaveBeenCalledWith('/api/v1/auth/me');
      expect(result.authenticated).toBe(true);
      expect(result.email).toBe('user@example.com');
      expect(result.admin).toBe(false);
    });

    it('should return admin status when user is admin', async () => {
      (globalThis.fetch as any).mockResolvedValueOnce({
        ok: true,
        json: async () => ({
          authenticated: true,
          email: 'admin@example.com',
          admin: true,
        }),
      });

      const result = await getAuthStatus();

      expect(result.admin).toBe(true);
    });

    it('should return unauthenticated status when fetch fails', async () => {
      (globalThis.fetch as any).mockResolvedValueOnce({
        ok: false,
        status: 401,
        statusText: 'Unauthorized',
      });

      const result = await getAuthStatus();

      expect(result).toEqual({ authenticated: false, email: '', admin: false });
    });

    it('should return unauthenticated status when user is not logged in', async () => {
      (globalThis.fetch as any).mockResolvedValueOnce({
        ok: true,
        json: async () => ({ authenticated: false, email: '', admin: false }),
      });

      const result = await getAuthStatus();

      expect(result.authenticated).toBe(false);
      expect(result.email).toBe('');
    });
  });

  describe('logout', () => {
    beforeEach(() => {
      Object.defineProperty( document, 'cookie', {
        writable: true,
        value: 'XSRF-TOKEN=test-csrf-token',
      } );
    } );

    it('should call POST /api/v1/auth/logout with X-XSRF-TOKEN header', async () => {
      (globalThis.fetch as any).mockResolvedValueOnce({ ok: true });

      await logout();

      expect(globalThis.fetch).toHaveBeenCalledWith('/api/v1/auth/logout', {
        method: 'POST',
        headers: { 'X-XSRF-TOKEN': 'test-csrf-token' },
      });
    });

    it('should read CSRF token from XSRF-TOKEN cookie', async () => {
      Object.defineProperty( document, 'cookie', {
        writable: true,
        value: 'JSESSIONID=abc123; XSRF-TOKEN=my-csrf-value; other=foo',
      } );
      (globalThis.fetch as any).mockResolvedValueOnce({ ok: true });

      await logout();

      const [ , options ] = (globalThis.fetch as any).mock.calls[0];
      expect( options.headers['X-XSRF-TOKEN'] ).toBe( 'my-csrf-value' );
    });

    it('should send empty X-XSRF-TOKEN header when cookie is absent', async () => {
      Object.defineProperty( document, 'cookie', { writable: true, value: '' } );
      (globalThis.fetch as any).mockResolvedValueOnce({ ok: true });

      await logout();

      const [ , options ] = (globalThis.fetch as any).mock.calls[0];
      expect( options.headers['X-XSRF-TOKEN'] ).toBe( '' );
    });

    it('should resolve without error even if server returns error status', async () => {
      (globalThis.fetch as any).mockResolvedValueOnce({ ok: false, status: 500 });

      await expect(logout()).resolves.toBeUndefined();
    });

    it('should call fetch exactly once', async () => {
      (globalThis.fetch as any).mockResolvedValueOnce({ ok: true });

      await logout();

      expect(globalThis.fetch).toHaveBeenCalledTimes(1);
    });
  });

  describe('cancelRequest', () => {
    const REQUEST_ID = '66d4a2cf-8fe6-49aa-8292-f615f865a159';

    beforeEach(() => {
      Object.defineProperty( document, 'cookie', {
        writable: true,
        value: 'XSRF-TOKEN=cancel-csrf-token',
      } );
    } );

    it('should POST to correct cancel URL with X-XSRF-TOKEN header', async () => {
      (globalThis.fetch as any).mockResolvedValueOnce({ ok: true });

      await cancelRequest( REQUEST_ID );

      expect(globalThis.fetch).toHaveBeenCalledWith(
        `/api/v1/request/${REQUEST_ID}/cancel`,
        {
          method: 'POST',
          headers: { 'X-XSRF-TOKEN': 'cancel-csrf-token' },
        }
      );
    });

    it('should read CSRF token from XSRF-TOKEN cookie', async () => {
      Object.defineProperty( document, 'cookie', {
        writable: true,
        value: 'JSESSIONID=sess123; XSRF-TOKEN=specific-token; other=val',
      } );
      (globalThis.fetch as any).mockResolvedValueOnce({ ok: true });

      await cancelRequest( REQUEST_ID );

      const [ , options ] = (globalThis.fetch as any).mock.calls[0];
      expect( options.headers['X-XSRF-TOKEN'] ).toBe( 'specific-token' );
    });

    it('should send empty X-XSRF-TOKEN header when cookie is absent', async () => {
      Object.defineProperty( document, 'cookie', { writable: true, value: '' } );
      (globalThis.fetch as any).mockResolvedValueOnce({ ok: true });

      await cancelRequest( REQUEST_ID );

      const [ , options ] = (globalThis.fetch as any).mock.calls[0];
      expect( options.headers['X-XSRF-TOKEN'] ).toBe( '' );
    });

    it('should resolve when server returns 200', async () => {
      (globalThis.fetch as any).mockResolvedValueOnce({ ok: true });

      await expect( cancelRequest( REQUEST_ID ) ).resolves.toBeUndefined();
    });

    it('should throw when server returns 403', async () => {
      (globalThis.fetch as any).mockResolvedValueOnce({
        ok: false,
        status: 403,
        statusText: 'Forbidden',
      });

      expect(cancelRequest(REQUEST_ID)).rejects.toThrow(
          '403 - Forbidden'
      );
    });

    it('should throw when server returns 500', async () => {
      (globalThis.fetch as any).mockResolvedValueOnce({
        ok: false,
        status: 500,
        statusText: 'Internal Server Error',
      });

      expect(cancelRequest(REQUEST_ID)).rejects.toThrow(
          '500 - Internal Server Error'
      );
    });

    it('should throw on network failure', async () => {
      (globalThis.fetch as any).mockRejectedValueOnce( new Error('Network error') );

      await expect( cancelRequest( REQUEST_ID ) ).rejects.toThrow('Network error');
    });

    it('should call fetch exactly once', async () => {
      (globalThis.fetch as any).mockResolvedValueOnce({ ok: true });

      await cancelRequest( REQUEST_ID );

      expect(globalThis.fetch).toHaveBeenCalledTimes(1);
    });
  });
});
