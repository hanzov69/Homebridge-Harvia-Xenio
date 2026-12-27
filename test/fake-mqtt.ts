import { createServer, type Server, type Socket } from 'node:net';
import type { AddressInfo } from 'node:net';

export interface Connection {
  clientId: string;
  username: string | undefined;
  password: string | undefined;
  will: { topic: string; payload: string; retain: boolean } | undefined;
}

export interface Message {
  topic: string;
  payload: string;
  retain: boolean;
  qos: number;
}

/** A stand-in for an MQTT 3.1.1 server: it accepts connections and keeps what is published. */
export class FakeBroker {
  connections: Connection[] = [];
  messages: Message[] = [];
  retained = new Map<string, string>();
  /** Refuse every login with "not authorized". */
  refuse = false;
  sockets: Socket[] = [];
  url = '';

  private server!: Server;

  async start(): Promise<void> {
    this.server = createServer((socket) => {
      this.sockets.push(socket);
      let buffer = Buffer.alloc(0);
      let will: Connection['will'];
      let clean = false;
      socket.on('error', () => undefined);
      socket.on('close', () => {
        if (will && !clean) this.store(will.topic, will.payload, will.retain, 0);
      });
      socket.on('data', (chunk) => {
        buffer = Buffer.concat([buffer, chunk]);
        for (;;) {
          const packet = nextPacket(buffer);
          if (!packet) return;
          buffer = buffer.subarray(packet.end);
          const type = packet.header >> 4;
          if (type === 1) {
            const connection = parseConnect(packet.body);
            this.connections.push(connection);
            will = connection.will;
            socket.write(Buffer.from([0x20, 0x02, 0x00, this.refuse ? 0x05 : 0x00]));
          } else if (type === 3) {
            const qos = (packet.header >> 1) & 3;
            const length = packet.body.readUInt16BE(0);
            const topic = packet.body.subarray(2, 2 + length).toString();
            let position = 2 + length;
            let id = 0;
            if (qos > 0) {
              id = packet.body.readUInt16BE(position);
              position += 2;
            }
            this.store(topic, packet.body.subarray(position).toString(), (packet.header & 1) !== 0, qos);
            if (qos === 1) socket.write(Buffer.from([0x40, 0x02, id >> 8, id & 0xff]));
          } else if (type === 12) {
            socket.write(Buffer.from([0xd0, 0x00]));
          } else if (type === 14) {
            clean = true;
            socket.end();
          }
        }
      });
    });
    await new Promise<void>((resolve) => this.server.listen(0, '127.0.0.1', resolve));
    this.url = `mqtt://127.0.0.1:${(this.server.address() as AddressInfo).port}`;
  }

  async stop(): Promise<void> {
    this.sockets.forEach((socket) => socket.destroy());
    await new Promise((resolve) => this.server.close(resolve));
  }

  /** Drop every client without a DISCONNECT, as a network failure would. */
  dropClients(): void {
    this.sockets.splice(0).forEach((socket) => socket.destroy());
  }

  private store(topic: string, payload: string, retain: boolean, qos: number): void {
    this.messages.push({ topic, payload, retain, qos });
    if (retain) this.retained.set(topic, payload);
  }
}

function nextPacket(buffer: Buffer): { header: number; body: Buffer; end: number } | undefined {
  if (buffer.length < 2) return undefined;
  let length = 0;
  let multiplier = 1;
  let offset = 1;
  let byte: number;
  do {
    if (offset >= buffer.length) return undefined;
    byte = buffer[offset++]!;
    length += (byte & 0x7f) * multiplier;
    multiplier *= 128;
  } while (byte & 0x80);
  if (buffer.length < offset + length) return undefined;
  return { header: buffer[0]!, body: buffer.subarray(offset, offset + length), end: offset + length };
}

function parseConnect(body: Buffer): Connection {
  let position = 0;
  const text = (): string => {
    const length = body.readUInt16BE(position);
    const value = body.subarray(position + 2, position + 2 + length).toString();
    position += 2 + length;
    return value;
  };
  text(); // protocol name
  position += 1; // protocol level
  const flags = body[position++]!;
  position += 2; // keep-alive
  const clientId = text();
  const will = flags & 0x04 ? { topic: text(), payload: text(), retain: (flags & 0x20) !== 0 } : undefined;
  const username = flags & 0x80 ? text() : undefined;
  const password = flags & 0x40 ? text() : undefined;
  return { clientId, username, password, will };
}
