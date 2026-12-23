export interface Session {
  id: string;
}

export interface CloseReason {
  closeCode: number;
  reasonPhrase: string;
}

export interface EndpointInfo {
  session: Session | null;
  closeReason: CloseReason | null;
}

export interface Endpoints {
  client: EndpointInfo | null;
  driver: EndpointInfo | null;
}

export interface SparkState {
  name: string;
  isFinal: boolean;
}

export interface SparkApp {
  appId: string;
  state: SparkState | null;
}

export interface SparkConfig {
  [key: string]: string;
}

export interface StopReasonInfo {
  status: string | null;
  reasonPhrase: string | null;
  errorMessage: string | null;
}

export interface RequestInfo {
  requestUUID: string;
  endpoints: Endpoints;
  sparkApp: SparkApp | null;
  sparkConfig: SparkConfig | null;
  startTime?: Date | null;
  completedTime?: Date | null;
  stopReasonInfo?: StopReasonInfo | null;
}

export interface RequestsV1Response {
  success: boolean;
  type: 'active' | 'history';
  requests: RequestInfo[];
  version: string;
}

export interface AuthStatus {
  authenticated: boolean;
  email: string;
  admin: boolean;
}

export interface OAuthProvider {
  registrationId: string;
  name: string;
}

export interface AuthConfig {
  oauthEnabled: boolean;
  providers: OAuthProvider[];
}
