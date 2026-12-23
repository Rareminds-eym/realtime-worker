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

export class LiveKitValidationError extends Error {
  constructor(code: string) {
    super(code);
    this.name = 'LiveKitValidationError';
  }
}

function requireNonEmptyString(value: unknown, field: string): string {
  if (typeof value !== 'string' || !value.trim()) {
    throw new LiveKitValidationError(`INVALID_${field.toUpperCase()}`);
  }
  return value.trim();
}

function validatePositiveInt(
  value: unknown,
  field: string,
  min: number,
  max: number,
): number | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== 'number' || !Number.isInteger(value) || value < min || value > max) {
    throw new LiveKitValidationError(`INVALID_${field.toUpperCase()}`);
  }
  return value;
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
  if (sources === undefined) return undefined;
  if (!Array.isArray(sources)) {
    throw new LiveKitValidationError('INVALID_TRACK_SOURCES');
  }
  const mapped: TrackSource[] = [];
  for (const s of sources) {
    if (s === 'camera') mapped.push(TrackSource.CAMERA);
    else if (s === 'microphone') mapped.push(TrackSource.MICROPHONE);
    else if (s === 'screen_share') {
      mapped.push(TrackSource.SCREEN_SHARE);
      mapped.push(TrackSource.SCREEN_SHARE_AUDIO);
    } else {
      throw new LiveKitValidationError('INVALID_TRACK_SOURCE');
    }
  }
  return mapped.length > 0 ? mapped : undefined;
}

const LIVEKIT_RPC_TIMEOUT_MS = 10_000;

async function withLiveKitTimeout<T>(promise: Promise<T>, timeoutMs = LIVEKIT_RPC_TIMEOUT_MS): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([
      promise,
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(new Error('LIVEKIT_TIMEOUT')), timeoutMs);
      }),
    ]);
  } finally {
    if (timer !== undefined) clearTimeout(timer);
  }
}

function isRoomNotFoundError(err: unknown): boolean {
  if (!err || typeof err !== 'object') return false;
  const status = (err as { status?: unknown }).status;
  if (status === 404) return true;
  const msg = err instanceof Error ? err.message : String(err);
  return /not[\s_-]*found|does not exist/i.test(msg);
}

export async function createLiveKitRoom(
  env: LiveKitEnv,
  input: {
    roomName: string;
    maxParticipants?: number;
    emptyTimeoutSeconds?: number;
  },
): Promise<{ sid?: string; name?: string }> {
  const roomName = requireNonEmptyString(input?.roomName, 'room_name');
  const maxParticipants = validatePositiveInt(input?.maxParticipants, 'max_participants', 1, 10000);
  const emptyTimeout =
    validatePositiveInt(input?.emptyTimeoutSeconds, 'empty_timeout_seconds', 10, 86400) ?? 300;

  const cfg = getLiveKitConfig(env);
  const client = new RoomServiceClient(cfg.httpUrl, cfg.apiKey, cfg.apiSecret);
  const room = await withLiveKitTimeout(
    client.createRoom({
      name: roomName,
      maxParticipants,
      emptyTimeout,
    }),
  );
  return { sid: room.sid, name: room.name };
}

export async function closeLiveKitRoom(env: LiveKitEnv, roomName: string): Promise<void> {
  const validRoomName = requireNonEmptyString(roomName, 'room_name');
  const cfg = getLiveKitConfig(env);
  const client = new RoomServiceClient(cfg.httpUrl, cfg.apiKey, cfg.apiSecret);
  try {
    await withLiveKitTimeout(client.deleteRoom(validRoomName));
  } catch (err) {
    if (isRoomNotFoundError(err)) return;
    throw err;
  }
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
  const roomName = requireNonEmptyString(input?.roomName, 'room_name');
  const identity = requireNonEmptyString(input?.identity, 'identity');
  if (input?.isHost !== undefined && typeof input.isHost !== 'boolean') {
    throw new LiveKitValidationError('INVALID_IS_HOST');
  }
  if (input?.canPublish !== undefined && typeof input.canPublish !== 'boolean') {
    throw new LiveKitValidationError('INVALID_CAN_PUBLISH');
  }
  const isHost = input?.isHost ?? false;
  const ttlSeconds = validatePositiveInt(input?.ttlSeconds, 'ttl_seconds', 60, 86400) ?? 7200;
  const canPublishSources = toTrackSources(input?.canPublishSources);

  const cfg = getLiveKitConfig(env);
  const at = new AccessToken(cfg.apiKey, cfg.apiSecret, {
    identity,
    name: typeof input?.name === 'string' ? input.name : undefined,
    ttl: ttlSeconds,
  });

  at.addGrant({
    roomJoin: true,
    room: roomName,
    roomAdmin: isHost,
    canSubscribe: true,
    canPublish: input?.canPublish ?? isHost,
    canPublishData: true,
    canPublishSources,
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
): Promise<{ ok: true }> {
  const roomName = requireNonEmptyString(input?.roomName, 'room_name');
  const identity = requireNonEmptyString(input?.identity, 'identity');
  if (typeof input?.canPublish !== 'boolean') {
    throw new LiveKitValidationError('INVALID_CAN_PUBLISH');
  }
  const canPublishSources = toTrackSources(input?.canPublishSources);

  const cfg = getLiveKitConfig(env);
  const client = new RoomServiceClient(cfg.httpUrl, cfg.apiKey, cfg.apiSecret);
  await withLiveKitTimeout(
    client.updateParticipant(roomName, identity, {
      permission: {
        canSubscribe: true,
        canPublish: input.canPublish,
        canPublishData: true,
        canPublishSources,
      },
    }),
  );
  return { ok: true };
}

export async function verifyLiveKitWebhook(
  env: LiveKitEnv,
  rawBody: string,
  authHeader: string | null,
): Promise<Record<string, unknown>> {
  if (typeof rawBody !== 'string') {
    throw new LiveKitValidationError('INVALID_RAW_BODY');
  }
  if (!authHeader || typeof authHeader !== 'string' || !authHeader.trim()) {
    throw new Error('MISSING_WEBHOOK_SIGNATURE');
  }

  const cfg = getLiveKitConfig(env);
  const receiver = new WebhookReceiver(cfg.apiKey, cfg.apiSecret);
  let event: Awaited<ReturnType<WebhookReceiver['receive']>>;
  try {
    event = await receiver.receive(rawBody, authHeader);
  } catch {
    throw new Error('INVALID_WEBHOOK_SIGNATURE');
  }
  return JSON.parse(JSON.stringify(event)) as Record<string, unknown>;
}
