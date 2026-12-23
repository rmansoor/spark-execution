import { RequestsV1Response, AuthStatus, AuthConfig } from './types';

const BASE_URL = '/api/v1/requests';
const CANCEL_OPERATION_BASE_URL = '/api/v1/request';
const AUTH_BASE_URL = '/api/v1/auth';

function getCsrfToken(): string {
  return document.cookie
    .split( '; ' )
    .find( c => c.startsWith( 'XSRF-TOKEN=' ) )
    ?.split( '=' )[ 1 ] ?? '';
}

export async function getAuthConfig(): Promise<AuthConfig> {
  const response = await fetch( `${AUTH_BASE_URL}/providers`);
  if ( !response.ok ) {
    return { oauthEnabled: false, providers: [] };
  }
  return response.json();
}

export async function getAuthStatus(): Promise<AuthStatus> {
  const response = await fetch( `${AUTH_BASE_URL}/me` );
  if ( !response.ok ) {
    return { authenticated: false, email: '', admin: false };
  }
  return response.json();
}

export async function logout(): Promise<void> {
  await fetch( `${AUTH_BASE_URL}/logout`, {
    method: 'POST',
    headers: { 'X-XSRF-TOKEN': getCsrfToken() }
  } );
}

export async function getActiveRequests(): Promise<RequestsV1Response> {
  const response = await fetch(`${BASE_URL}/active`);
  if (!response.ok) {
    throw new Error(`Error Code: ${response.status}\nMessage: ${response.statusText}`);
  }
  return response.json();
}

export async function getHistoricalRequests(): Promise<RequestsV1Response> {
  const response = await fetch(`${BASE_URL}/history`);
  if (!response.ok) {
    throw new Error(`Error Code: ${response.status}\nMessage: ${response.statusText}`);
  }
  return response.json();
}

export async function cancelRequest( id: string ): Promise<void> {
  const response = await fetch( `${CANCEL_OPERATION_BASE_URL}/${id}/cancel`, {
    method: 'POST',
    headers: { 'X-XSRF-TOKEN': getCsrfToken() }
  } );
  if ( !response.ok ) {
    let errorMessage = response.statusText;
    try {
      const errorBody = await response.json();
      if (errorBody.message) {
        errorMessage = errorBody.message;
      }
    } catch {
      // If response is not JSON, use statusText
    }
    throw new Error( `${response.status} - ${errorMessage}` );
  }
}
