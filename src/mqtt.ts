import { randomBytes } from 'node:crypto';
import { connect, type MqttClient } from 'mqtt';
import type { Sauna, SaunaLog } from './sauna.js';
import type { MqttSettings } from './settings.js';

/** Everything the plugin knows about a sauna, by the name it is published under. Unknown is null. */
export type SaunaValues = Record<string, string | number | boolean | null>;

export function saunaValues(sauna: Sauna): SaunaValues {
  const orNull = <T>(value: T | undefined): T | null => (value === undefined ? null : value);
  return {
    name: orNull(sauna.name),
    reachable: sauna.reachable,
    on: sauna.isOn,
    ready: sauna.ready,
    drying: sauna.isDrying,
    heatOn: orNull(sauna.heatOn),
    doorOpen: orNull(sauna.doorOpen),
    canStartRemotely: orNull(sauna.canStartRemotely),
    temperature: orNull(sauna.temperature),
    humidity: orNull(sauna.humidity),
    targetTemperature: orNull(sauna.number('targetTemp')),
    targetHumidity: orNull(sauna.number('targetRh')),
    sessionMinutes: orNull(sauna.number('onTime')),
    remainingSeconds: sauna.remainingSeconds,
    light: orNull(sauna.toggle('light')),
    fan: orNull(sauna.toggle('fan')),
    steamer: orNull(sauna.toggle('steamEn')),
    aroma: orNull(sauna.toggle('aromaEn')),
    dehumidifier: orNull(sauna.toggle('dehumEn')),
    autoLight: orNull(sauna.toggle('autoLight')),
    autoFan: orNull(sauna.toggle('autoFan')),
  };
}

/** A device id as one topic level: no separators, wildcards or blanks. */
export function topicLevel(text: string): string {
  return text.replace(/[/+#\s\u0000]/g, '_') || 'sauna';
}

/** The server for the log, without any login that was put in the address. */
export function serverName(url: string): string {
  try {
    const { protocol, host } = new URL(url);
    return `${protocol}//${host}`;
  } catch {
    return 'the MQTT server';
  }
}

/**
 * Publishes the state of every sauna to an MQTT server, for logging and for
 * other home automation. Every topic is retained, so a reader that connects
 * later still gets the last value. Nothing is read from the server.
 */
export class MqttPublisher {
  private client: MqttClient | undefined;
  /** The last payload sent on each topic, so that unchanged values are not repeated. */
  private readonly sent = new Map<string, string>();
  private readonly saunas = new Map<Sauna, () => void>();
  private failures = 0;
  private everConnected = false;
  private stopped = false;

  constructor(
    private readonly settings: MqttSettings,
    private readonly log: SaunaLog,
    private readonly reconnectMs = 10_000,
  ) {}

  get availabilityTopic(): string {
    return `${this.settings.topic}/availability`;
  }

  start(): void {
    const { url, username, password } = this.settings;
    // MQTT 3.1.1 has no password without a username; the library would fail silently on every try.
    if (password && !username) this.log.warn('The MQTT password needs a username next to it. Connecting without a login.');
    const client = connect(url, {
      clientId: `homebridge-harvia-xenio-${randomBytes(4).toString('hex')}`,
      username: username || undefined,
      password: username && password ? password : undefined,
      reconnectPeriod: this.reconnectMs,
      connectTimeout: 15_000,
      // Only the latest values matter; nothing is kept while the server is away.
      queueQoSZero: false,
      resubscribe: false,
      will: { topic: this.availabilityTopic, payload: Buffer.from('offline'), qos: 0, retain: true },
    });
    this.client = client;
    client.on('connect', () => {
      this.log.info(`${this.everConnected ? 'Connected again' : 'Connected'} to ${serverName(url)}, publishing under "${this.settings.topic}/".`);
      this.everConnected = true;
      this.failures = 0;
      // The server may have lost the retained values while it was away.
      this.sent.clear();
      this.publish(this.availabilityTopic, 'online');
      this.saunas.forEach((_, sauna) => this.publishSauna(sauna));
    });
    client.on('error', (error) => {
      this.failures += 1;
      const message = `MQTT problem with ${serverName(url)}: ${error.message}`;
      if (this.failures === 1) this.log.warn(message);
      else this.log.debug(message);
    });
    client.on('close', () => {
      if (!this.stopped) this.log.debug(`The connection to ${serverName(url)} closed.`);
    });
  }

  /** Publish this sauna now and after each change. */
  track(sauna: Sauna): void {
    if (this.saunas.has(sauna)) return;
    const listener = (): void => this.publishSauna(sauna);
    this.saunas.set(sauna, listener);
    sauna.on('change', listener);
    this.publishSauna(sauna);
  }

  async stop(): Promise<void> {
    this.stopped = true;
    this.saunas.forEach((listener, sauna) => sauna.off('change', listener));
    this.saunas.clear();
    const client = this.client;
    if (!client) return;
    this.client = undefined;
    try {
      if (client.connected) await client.publishAsync(this.availabilityTopic, 'offline', { retain: true });
      await client.endAsync();
    } catch (error) {
      this.log.debug(`MQTT did not close cleanly: ${error instanceof Error ? error.message : String(error)}`);
    }
  }

  private publishSauna(sauna: Sauna): void {
    if (!this.client?.connected) return;
    const base = `${this.settings.topic}/${topicLevel(sauna.id)}`;
    const values = saunaValues(sauna);
    for (const [key, value] of Object.entries(values)) this.publish(`${base}/${key}`, JSON.stringify(value));
    this.publish(`${base}/state`, JSON.stringify(values));
  }

  private publish(topic: string, payload: string): void {
    if (this.sent.get(topic) === payload) return;
    this.sent.set(topic, payload);
    this.client?.publish(topic, payload, { retain: true, qos: 0 }, (error) => {
      if (error) {
        this.sent.delete(topic);
        this.log.debug(`MQTT could not publish ${topic}: ${error.message}`);
      }
    });
  }
}
