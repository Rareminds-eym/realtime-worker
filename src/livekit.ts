import {
  AccessToken,
  RoomServiceClient,
  TrackSource,
  WebhookReceiver,
} from 'livekit-server-sdk';

export type ConnectTrackSource = 'camera' | 'microphone' | 'screen_share';

export interface LiveKitEnv {
  LIVEKIT_URL?: string;
  LIVEKIT_API_KEY?: string;
  LIVEKIT_API_SECRET?: string;
}

export interface LiveKitConfig {
  serverUrl: string;
  httpUrl: string;
  apiKey: string;
  apiSecret: string;
}

export function isLiveKitConfigured(env: LiveKitEnv): boolean {
  return Boolean(env.LIVEKIT_URL && env.LIVEKIT_API_KEY && env.LIVEKIT_API_SECRET);
}

export function getLiveKitConfig(env: LiveKitEnv): LiveKitConfig {
  const serverUrl = env.LIVEKIT_URL?.trim();
  const apiKey = env.LIVEKIT_API_KEY?.trim();
  const apiSecret = env.LIVEKIT_API_SECRET?.trim();

  if (!serverUrl || !apiKey || !apiSecret) {
    throw new Error('LIVEKIT_NOT_CONFIGURED');
  }

  const httpUrl = serverUrl
    .replace(/^wss:\/\//i, 'https://')
    .replace(/^ws:\/\//i, 'http://');

  return { serverUrl, httpUrl, apiKey, apiSecret };
}

function toTrackSources(sources?: ConnectTrackSource[]): TrackSource[] | undefined {
  if (!sources) return undefined;
  const mapped: TrackSource[] = [];
  for (const s of sources) {
    if (s === 'camera') mapped.push(TrackSource.CAMERA);
    else if (s === 'microphone') mapped.push(TrackSource.MICROPHONE);
    else if (s === 'screen_share') {
      mapped.push(TrackSource.SCREEN_SHARE);
      mapped.push(TrackSource.SCREEN_SHARE_AUDIO);
    }
  }
  return mapped;
}

export async function createLiveKitRoom(
  env: LiveKitEnv,
  input: {
    roomName: string;
    maxParticipants?: number;
    emptyTimeoutSeconds?: number;
  },
) {
  const cfg = getLiveKitConfig(env);
  const client = new RoomServiceClient(cfg.httpUrl, cfg.apiKey, cfg.apiSecret);
  return client.createRoom({
    name: input.roomName,
    maxParticipants: input.maxParticipants,
    emptyTimeout: input.emptyTimeoutSeconds ?? 300,
  });
}

export async function closeLiveKitRoom(env: LiveKitEnv, roomName: string): Promise<void> {
  const cfg = getLiveKitConfig(env);
  const client = new RoomServiceClient(cfg.httpUrl, cfg.apiKey, cfg.apiSecret);
  await client.deleteRoom(roomName);
}

export async function mintLiveKitToken(
  env: LiveKitEnv,
  input: {
    roomName: string;
    identity: string;
    name?: string;
    isHost?: boolean;
    canPublish?: boolean;
    canPublishSources?: ConnectTrackSource[];
    ttlSeconds?: number;
  },
): Promise<{ serverUrl: string; participantToken: string; expiresAt: string }> {
  const cfg = getLiveKitConfig(env);
  const ttlSeconds = input.ttlSeconds ?? 7200;

  const at = new AccessToken(cfg.apiKey, cfg.apiSecret, {
    identity: input.identity,
    name: input.name,
    ttl: ttlSeconds,
  });

  at.addGrant({
    roomJoin: true,
    room: input.roomName,
    roomAdmin: Boolean(input.isHost),
    canSubscribe: true,
    canPublish: input.canPublish ?? Boolean(input.isHost),
    canPublishData: true,
    canPublishSources: toTrackSources(input.canPublishSources),
  });

  const participantToken = await at.toJwt();
  const expiresAt = new Date(Date.now() + ttlSeconds * 1000).toISOString();

  return {
    serverUrl: cfg.serverUrl,
    participantToken,
    expiresAt,
  };
}

export async function updateLiveKitParticipantPermissions(
  env: LiveKitEnv,
  input: {
    roomName: string;
    identity: string;
    canPublish: boolean;
    canPublishSources?: ConnectTrackSource[];
  },
) {
  const cfg = getLiveKitConfig(env);
  const client = new RoomServiceClient(cfg.httpUrl, cfg.apiKey, cfg.apiSecret);
  return client.updateParticipant(input.roomName, input.identity, {
    permission: {
      canSubscribe: true,
      canPublish: input.canPublish,
      canPublishData: true,
      canPublishSources: toTrackSources(input.canPublishSources),
    },
  });
}

export async function verifyLiveKitWebhook(
  env: LiveKitEnv,
  rawBody: string,
  authHeader: string | null,
) {
  const cfg = getLiveKitConfig(env);
  if (!authHeader) {
    throw new Error('MISSING_WEBHOOK_SIGNATURE');
  }
  const receiver = new WebhookReceiver(cfg.apiKey, cfg.apiSecret);
  return receiver.receive(rawBody, authHeader);
}

export async function handleLiveKitRequest(request: Request, env: LiveKitEnv): Promise<Response> {
  const url = new URL(request.url);
  const method = request.method.toUpperCase();
  const path = url.pathname.replace(/^\/livekit\/?/, '').replace(/\/+$/, '');

  try {
    if (method === 'GET' && path === 'health') {
      return Response.json({ ok: true, livekitConfigured: isLiveKitConfigured(env) });
    }
    if (method === 'POST' && path === 'rooms') {
      const body = (await request.json()) as {
        roomName: string;
        maxParticipants?: number;
        emptyTimeoutSeconds?: number;
      };
      const room = await createLiveKitRoom(env, body);
      return Response.json({ room });
    }
    if (method === 'DELETE' && path.startsWith('rooms/')) {
      const roomName = decodeURIComponent(path.slice('rooms/'.length));
      await closeLiveKitRoom(env, roomName);
      return Response.json({ ok: true });
    }
    if (method === 'POST' && path === 'tokens') {
      const body = (await request.json()) as {
        roomName: string;
        identity: string;
        name?: string;
        isHost?: boolean;
        canPublish?: boolean;
        canPublishSources?: ConnectTrackSource[];
        ttlSeconds?: number;
      };
      const token = await mintLiveKitToken(env, body);
      return Response.json(token);
    }
    if (method === 'POST' && path === 'participants/permissions') {
      const body = (await request.json()) as {
        roomName: string;
        identity: string;
        canPublish: boolean;
        canPublishSources?: ConnectTrackSource[];
      };
      await updateLiveKitParticipantPermissions(env, body);
      return Response.json({ ok: true });
    }
    if (method === 'POST' && path === 'webhooks/verify') {
      const body = (await request.json()) as { rawBody: string; authHeader: string | null };
      const event = await verifyLiveKitWebhook(env, body.rawBody, body.authHeader);
      return Response.json({ event });
    }
    return Response.json({ error: 'Not Found' }, { status: 404 });
  } catch (err) {
    const message = err instanceof Error ? err.message : 'LIVEKIT_ERROR';
    const status = message === 'MISSING_WEBHOOK_SIGNATURE' ? 401 : message === 'LIVEKIT_NOT_CONFIGURED' ? 503 : 500;
    return Response.json({ error: message }, { status });
  }
}
