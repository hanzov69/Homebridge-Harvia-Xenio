import assert from 'node:assert/strict';
import { afterEach, beforeEach, test } from 'node:test';
import { MqttPublisher, saunaValues, serverName, topicLevel } from '../src/mqtt.js';
import { Sauna } from '../src/sauna.js';
import { mqttTopic, mqttUrl, parseSettings, type MqttSettings } from '../src/settings.js';
import type { JsonObject } from '../src/status.js';
import { until } from './fake-harvia.js';
import { FakeBroker } from './fake-mqtt.js';

const IDLE = { deviceId: 'xenio-1', displayName: 'Sauna', active: 0, statusCodes: 12, targetTemp: 80, targetRh: 0, onTime: 360, light: 0 };

class FakeCloud {
  reported: JsonObject = { ...IDLE };
  async getDeviceState(): Promise<JsonObject> {
    return { ...this.reported };
  }
  async requestStateChange(_id: string, payload: JsonObject): Promise<void> {
    Object.assign(this.reported, payload);
  }
}

let broker: FakeBroker;
let logs: string[];
const open: { stop(): Promise<void> }[] = [];

beforeEach(async () => {
  broker = new FakeBroker();
  await broker.start();
  logs = [];
});
afterEach(async () => {
  for (const item of open.splice(0)) await item.stop();
  await broker.stop();
});

function publisher(settings: Partial<MqttSettings> = {}, reconnectMs = 20): MqttPublisher {
  const add = (message: string): void => void logs.push(message);
  const log = { info: add, warn: (m: string) => add(`WARN ${m}`), error: add, debug: (m: string) => add(`DEBUG ${m}`) };
  const result = new MqttPublisher({ url: broker.url, username: '', password: '', topic: 'harvia', ...settings }, log, reconnectMs);
  open.push(result);
  result.start();
  return result;
}

async function sauna(): Promise<Sauna> {
  const silent = { info: () => undefined, warn: () => undefined, error: () => undefined, debug: () => undefined };
  const result = new Sauna('xenio-1', new FakeCloud(), {
    requireDoorClosed: true, requireRemoteStart: true, readyTemperature: undefined, staleAfterMs: 60_000,
  }, silent);
  open.push({ stop: async () => result.dispose() });
  await result.refresh();
  return result;
}

const json = (topic: string): unknown => JSON.parse(broker.retained.get(topic) ?? 'null');

test('the settings accept only a usable server address', () => {
  assert.equal(parseSettings({}).mqtt, undefined);
  assert.equal(parseSettings({ mqtt: {} }).mqtt, undefined);
  assert.equal(parseSettings({ mqtt: { url: '' } }).mqtt, undefined);
  assert.equal(parseSettings({ mqtt: { url: 'http://broker' } }).mqtt, undefined, 'not an MQTT address');
  assert.equal(parseSettings({ mqtt: { url: 'broker:1883' } }).mqtt, undefined, 'needs a scheme');
  assert.equal(mqttUrl('mqtt://'), undefined, 'needs a host');
  assert.deepEqual(parseSettings({ mqtt: { url: ' mqtts://broker.local:8883 ', username: 'u', password: 'p', topic: 'home/sauna' } }).mqtt,
    { url: 'mqtts://broker.local:8883', username: 'u', password: 'p', topic: 'home/sauna' });
  assert.equal(parseSettings({ mqtt: { url: 'ws://broker/mqtt' } }).mqtt?.topic, 'harvia', 'the default topic');
  assert.equal(mqttTopic('/home//sauna #1/'), 'home/sauna__1');
  assert.equal(mqttTopic('   '), 'harvia');
  assert.equal(mqttTopic(42), 'harvia');
  assert.equal(topicLevel('a/b+c#d e'), 'a_b_c_d_e');
  assert.equal(topicLevel(''), 'sauna');
  assert.equal(serverName('mqtt://user:secret@broker.local:1883'), 'mqtt://broker.local:1883');
  assert.equal(serverName('nonsense'), 'the MQTT server');
});

test('logs in, announces itself and publishes every value retained', async () => {
  publisher({ username: 'homebridge', password: 'secret-mqtt' });
  const target = await sauna();
  await until(() => broker.retained.get('harvia/availability') === 'online', 'the publisher to connect');
  assert.equal(broker.connections.length, 1);
  assert.equal(broker.connections[0]!.username, 'homebridge');
  assert.equal(broker.connections[0]!.password, 'secret-mqtt');
  assert.deepEqual(broker.connections[0]!.will, { topic: 'harvia/availability', payload: 'offline', retain: true });
  assert.match(logs[0]!, /^Connected to mqtt:\/\/127\.0\.0\.1:\d+, publishing under "harvia\/"\.$/);

  // Sauna tracked after the connection: it is published at once, then after each change.
  const publisherInstance = open[0] as MqttPublisher;
  publisherInstance.track(target);
  await until(() => broker.retained.has('harvia/xenio-1/state'), 'the first state');
  assert.equal(json('harvia/xenio-1/on'), false);
  assert.equal(json('harvia/xenio-1/temperature'), null, 'no measurement yet');
  assert.equal(json('harvia/xenio-1/targetTemperature'), 80);
  assert.equal(json('harvia/xenio-1/name'), 'Sauna');
  assert.deepEqual(json('harvia/xenio-1/state'), saunaValues(target));
  assert.ok(broker.messages.every((message) => message.retain && message.qos === 0));

  target.applyState({ ...IDLE, active: 1, statusCodes: 14, light: 1 });
  target.applyTelemetry({ data: { temperature: 82, humidity: 12, heatOn: true, remainingTime: 90 }, timestamp: Date.now() });
  await until(() => json('harvia/xenio-1/temperature') === 82, 'the measurement');
  assert.equal(json('harvia/xenio-1/on'), true);
  assert.equal(json('harvia/xenio-1/light'), true);
  assert.equal(json('harvia/xenio-1/heatOn'), true);
  assert.equal(json('harvia/xenio-1/doorOpen'), true);
  assert.equal(json('harvia/xenio-1/humidity'), 12);
  assert.equal(json('harvia/xenio-1/ready'), true);
  const state = json('harvia/xenio-1/state') as Record<string, unknown>;
  assert.equal(state.temperature, 82);
  assert.ok(Number(state.remainingSeconds) > 5390 && Number(state.remainingSeconds) <= 5400, String(state.remainingSeconds));
});

test('repeats nothing that did not change', async () => {
  const instance = publisher();
  const target = await sauna();
  instance.track(target);
  await until(() => broker.retained.has('harvia/xenio-1/state'), 'the first state');
  const before = broker.messages.length;
  target.applyState({ ...IDLE });
  target.applyState({ ...IDLE });
  await new Promise((resolve) => setTimeout(resolve, 50));
  assert.equal(broker.messages.length, before);
  target.applyState({ ...IDLE, targetTemp: 90 });
  await until(() => json('harvia/xenio-1/targetTemperature') === 90, 'the new target');
  const topics = broker.messages.slice(before).map((message) => message.topic);
  assert.deepEqual(topics, ['harvia/xenio-1/targetTemperature', 'harvia/xenio-1/state']);
});

test('says offline on shutdown, and publishes everything again after a reconnection', async () => {
  const instance = publisher();
  const target = await sauna();
  instance.track(target);
  await until(() => broker.retained.has('harvia/xenio-1/state'), 'the first state');

  broker.retained.clear();
  broker.dropClients();
  await until(() => broker.retained.get('harvia/availability') === 'offline', 'the will');
  await until(() => broker.retained.has('harvia/xenio-1/state'), 'the state after reconnecting');
  assert.equal(broker.retained.get('harvia/availability'), 'online');
  assert.equal(broker.connections.length, 2);
  assert.ok(logs.some((line) => line.startsWith('Connected again to')), logs.join('\n'));

  await instance.stop();
  assert.equal(broker.retained.get('harvia/availability'), 'offline');
  target.applyState({ ...IDLE, targetTemp: 95 });
  await new Promise((resolve) => setTimeout(resolve, 30));
  assert.equal(json('harvia/xenio-1/targetTemperature'), 80, 'nothing is published after stop');
});

test('an unreachable server is warned about once, not on every retry', async () => {
  const port = Number(new URL(broker.url).port);
  await broker.stop();
  broker = new FakeBroker(); // afterEach stops this one
  await broker.start();
  publisher({ url: `mqtt://127.0.0.1:${port}` });
  await until(() => logs.filter((line) => line.startsWith('DEBUG MQTT problem')).length >= 2, 'repeated failures');
  assert.equal(logs.filter((line) => line.startsWith('WARN')).length, 1, logs.join('\n'));
  assert.ok(!logs.some((line) => line.includes('secret')));
});

test('a refused login is reported', async () => {
  broker.refuse = true;
  publisher({ username: 'homebridge', password: 'wrong-secret' });
  await until(() => logs.some((line) => line.startsWith('WARN MQTT problem')), 'the warning');
  assert.match(logs.find((line) => line.startsWith('WARN'))!, /Not authorized/i);
  assert.ok(!logs.some((line) => line.includes('wrong-secret')));
});

test('a password without a username is pointed out instead of failing silently', async () => {
  publisher({ password: 'secret-mqtt' });
  await until(() => broker.retained.get('harvia/availability') === 'online', 'the connection');
  assert.ok(logs.some((line) => line.startsWith('WARN The MQTT password needs a username')), logs.join(', '));
  assert.equal(broker.connections[0]!.password, undefined);
  assert.ok(!logs.some((line) => line.includes('secret-mqtt')));
});
