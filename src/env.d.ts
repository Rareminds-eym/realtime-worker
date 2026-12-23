/**
 * Environment bindings for Realtime Worker
 */
export interface Env {
  // Durable Object binding
  REALTIME_HUB: DurableObjectNamespace;

  // Queue binding
  REALTIME_EVENTS_QUEUE: Queue<unknown>;

  // Service bindings
  SSO_SERVICE: any;

  // LiveKit Cloud credentials (optional secrets)
  LIVEKIT_URL?: string;
  LIVEKIT_API_KEY?: string;
  LIVEKIT_API_SECRET?: string;
}
