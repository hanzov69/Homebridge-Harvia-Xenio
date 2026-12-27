export const PLUGIN_NAME = 'homebridge-harvia-xenio';
export const PLATFORM_NAME = 'HarviaXenio';

export const MIN_TARGET_TEMP = 40;
export const MAX_TARGET_TEMP = 110;

export interface Settings {
  username: string;
  password: string;
  pollSeconds: number;
  requireDoorClosed: boolean;
  requireRemoteStart: boolean;
  /** Fixed "ready" temperature, or undefined to use the target temperature. */
  readyTemperature: number | undefined;
  features: Record<FeatureKey, boolean>;
  /** Undefined when no MQTT server is configured. */
  mqtt: MqttSettings | undefined;
}

export interface MqttSettings {
  url: string;
  username: string;
  password: string;
  /** The first level of every topic, without a trailing slash. */
  topic: string;
}

export const MQTT_PROTOCOLS = ['mqtt:', 'mqtts:', 'ws:', 'wss:'];
export const DEFAULT_MQTT_TOPIC = 'harvia';

/** Accessories that can be switched on or off, with their defaults. */
export const FEATURE_DEFAULTS = {
  temperatureSensor: true,
  doorSensor: true,
  readySensor: true,
  remoteStartSensor: true,
  sessionTimer: true,
  light: true,
  fan: false,
  steamer: false,
  humiditySensor: false,
  aroma: false,
  dehumidifier: false,
  autoLight: false,
  autoFan: false,
  powerSwitch: false,
} as const;

export type FeatureKey = keyof typeof FEATURE_DEFAULTS;

function clampedNumber(value: unknown, fallback: number, min: number, max: number): number {
  const n = typeof value === 'string' && value.trim() !== '' ? Number(value) : value;
  if (typeof n !== 'number' || !Number.isFinite(n)) return fallback;
  return Math.min(max, Math.max(min, Math.round(n)));
}

/** Read the platform config defensively: it may have been edited by hand. */
export function parseSettings(config: Record<string, unknown>): Settings {
  const bool = (key: string, fallback: boolean): boolean => {
    const value = config[key];
    return typeof value === 'boolean' ? value : fallback;
  };
  const features = {} as Record<FeatureKey, boolean>;
  for (const key of Object.keys(FEATURE_DEFAULTS) as FeatureKey[]) {
    features[key] = bool(key, FEATURE_DEFAULTS[key]);
  }
  const ready = config.readyTemperature;
  return {
    username: typeof config.username === 'string' ? config.username.trim() : '',
    password: typeof config.password === 'string' ? config.password : '',
    pollSeconds: clampedNumber(config.pollSeconds, 60, 30, 600),
    requireDoorClosed: bool('requireDoorClosed', true),
    requireRemoteStart: bool('requireRemoteStart', true),
    readyTemperature: ready === undefined || ready === null || ready === ''
      ? undefined
      : clampedNumber(ready, 0, 30, MAX_TARGET_TEMP) || undefined,
    features,
    mqtt: parseMqtt(config.mqtt),
  };
}

/** The MQTT server address from the config, or undefined when it is missing or unusable. */
export function mqttUrl(value: unknown): string | undefined {
  if (typeof value !== 'string' || value.trim() === '') return undefined;
  try {
    const url = new URL(value.trim());
    return MQTT_PROTOCOLS.includes(url.protocol) && url.hostname !== '' ? url.href : undefined;
  } catch {
    return undefined;
  }
}

/** The base topic from the config: no wildcards, no empty levels, and never empty. */
export function mqttTopic(value: unknown): string {
  if (typeof value !== 'string') return DEFAULT_MQTT_TOPIC;
  const levels = value.split('/').map((level) => level.trim().replace(/[+#\s\u0000]/g, '_')).filter((level) => level !== '');
  return levels.length > 0 ? levels.join('/') : DEFAULT_MQTT_TOPIC;
}

function parseMqtt(value: unknown): MqttSettings | undefined {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) return undefined;
  const config = value as Record<string, unknown>;
  const url = mqttUrl(config.url);
  if (!url) return undefined;
  return {
    url,
    username: typeof config.username === 'string' ? config.username : '',
    password: typeof config.password === 'string' ? config.password : '',
    topic: mqttTopic(config.topic),
  };
}
