export type MqttQos = 0 | 1;
export type MqttProtocolVersion = 4 | 5;

export type MqttClientPacket =
  | {
      readonly type: "CONNECT";
      readonly protocolVersion: MqttProtocolVersion;
      readonly cleanSession: boolean;
      readonly keepAliveSeconds: number;
      readonly clientId: string;
    }
  | {
      readonly type: "PUBLISH";
      readonly dup: boolean;
      readonly qos: MqttQos;
      readonly retain: boolean;
      readonly topic: string;
      readonly packetId?: number;
      readonly payload: Uint8Array;
    }
  | {
      readonly type: "PUBACK";
      readonly packetId: number;
      readonly reasonCode?: number;
    }
  | {
      readonly type: "SUBSCRIBE";
      readonly packetId: number;
      readonly subscriptions: ReadonlyArray<{ readonly filter: string; readonly qos: MqttQos }>;
    }
  | { readonly type: "PINGREQ" }
  | { readonly type: "DISCONNECT"; readonly reasonCode?: number };

export type MqttServerPacket =
  | { readonly type: "CONNACK"; readonly sessionPresent: boolean; readonly returnCode: number }
  | {
      readonly type: "PUBLISH";
      readonly dup: boolean;
      readonly qos: MqttQos;
      readonly retain: boolean;
      readonly topic: string;
      readonly packetId?: number;
      readonly payload: Uint8Array;
    }
  | { readonly type: "PUBACK"; readonly packetId: number; readonly reasonCode?: number }
  | {
      readonly type: "SUBACK";
      readonly packetId: number;
      readonly reasonCodes: ReadonlyArray<number>;
    }
  | { readonly type: "PINGRESP" }
  | { readonly type: "DISCONNECT"; readonly reasonCode?: number };

const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder();

const encodeVarInt = (value: number): Uint8Array => {
  const out: number[] = [];
  let x = value;
  do {
    let encodedByte = x % 128;
    x = Math.floor(x / 128);
    if (x > 0) encodedByte |= 0x80;
    out.push(encodedByte);
  } while (x > 0);
  return Uint8Array.from(out);
};

const encodeUtf8String = (str: string): Uint8Array => {
  const bytes = textEncoder.encode(str);
  const out = new Uint8Array(2 + bytes.length);
  out[0] = (bytes.length >> 8) & 0xff;
  out[1] = bytes.length & 0xff;
  out.set(bytes, 2);
  return out;
};

const concatBytes = (...parts: ReadonlyArray<Uint8Array>): Uint8Array => {
  const total = parts.reduce((acc, p) => acc + p.length, 0);
  const out = new Uint8Array(total);
  let offset = 0;
  for (const p of parts) {
    out.set(p, offset);
    offset += p.length;
  }
  return out;
};

const framePacket = (firstByte: number, body: Uint8Array): Uint8Array =>
  concatBytes(Uint8Array.of(firstByte), encodeVarInt(body.length), body);

export const encodePacket = (
  pkt: MqttClientPacket,
  version: MqttProtocolVersion = 5,
): Uint8Array => {
  switch (pkt.type) {
    case "CONNECT": {
      const connectFlags = pkt.cleanSession ? 0x02 : 0x00;
      const proto = concatBytes(
        encodeUtf8String("MQTT"),
        Uint8Array.of(
          version,
          connectFlags,
          (pkt.keepAliveSeconds >> 8) & 0xff,
          pkt.keepAliveSeconds & 0xff,
        ),
        version === 5 ? Uint8Array.of(0x00) : new Uint8Array(0),
        encodeUtf8String(pkt.clientId),
      );
      return framePacket(0x10, proto);
    }
    case "PUBLISH": {
      const flags = (pkt.dup ? 0x08 : 0x00) | ((pkt.qos & 0x03) << 1) | (pkt.retain ? 0x01 : 0x00);
      const packetIdBytes =
        pkt.qos > 0 && pkt.packetId !== undefined
          ? Uint8Array.of((pkt.packetId >> 8) & 0xff, pkt.packetId & 0xff)
          : new Uint8Array(0);
      const props = version === 5 ? Uint8Array.of(0x00) : new Uint8Array(0);
      return framePacket(
        0x30 | flags,
        concatBytes(encodeUtf8String(pkt.topic), packetIdBytes, props, pkt.payload),
      );
    }
    case "PUBACK": {
      if (version === 5 && pkt.reasonCode !== undefined) {
        return framePacket(
          0x40,
          Uint8Array.of((pkt.packetId >> 8) & 0xff, pkt.packetId & 0xff, pkt.reasonCode, 0x00),
        );
      }
      return framePacket(0x40, Uint8Array.of((pkt.packetId >> 8) & 0xff, pkt.packetId & 0xff));
    }
    case "SUBSCRIBE": {
      const props = version === 5 ? Uint8Array.of(0x00) : new Uint8Array(0);
      const subs = pkt.subscriptions.map((s) =>
        concatBytes(encodeUtf8String(s.filter), Uint8Array.of(s.qos & 0x03)),
      );
      return framePacket(
        0x82,
        concatBytes(Uint8Array.of((pkt.packetId >> 8) & 0xff, pkt.packetId & 0xff), props, ...subs),
      );
    }
    case "PINGREQ":
      return Uint8Array.of(0xc0, 0x00);
    case "DISCONNECT":
      return version === 5 && pkt.reasonCode !== undefined
        ? framePacket(0xe0, Uint8Array.of(pkt.reasonCode, 0x00))
        : Uint8Array.of(0xe0, 0x00);
  }
};

const readVarInt = (
  buf: Uint8Array,
  offset: number,
): { readonly value: number; readonly nextOffset: number } | undefined => {
  let multiplier = 1;
  let value = 0;
  let pos = offset;
  while (pos < buf.length) {
    const byte = buf[pos++]!;
    value += (byte & 0x7f) * multiplier;
    if ((byte & 0x80) === 0) return { value, nextOffset: pos };
    multiplier *= 128;
    if (multiplier > 128 * 128 * 128) return undefined;
  }
  return undefined;
};

const skipMqtt5Props = (buf: Uint8Array, offset: number): number => {
  const len = readVarInt(buf, offset);
  return len ? len.nextOffset + len.value : offset;
};

export class MqttFrameReader {
  private buffer: Uint8Array = new Uint8Array(0);

  push(chunk: Uint8Array): void {
    if (chunk.length === 0) return;
    const next = new Uint8Array(this.buffer.length + chunk.length);
    next.set(this.buffer, 0);
    next.set(chunk, this.buffer.length);
    this.buffer = next;
  }

  pull(
    version: MqttProtocolVersion = 5,
  ):
    | { readonly kind: "need_more" }
    | { readonly kind: "packet"; readonly packet: MqttServerPacket } {
    if (this.buffer.length < 2) return { kind: "need_more" };
    const firstByte = this.buffer[0]!;
    const rem = readVarInt(this.buffer, 1);
    if (!rem) return { kind: "need_more" };
    const totalLen = rem.nextOffset + rem.value;
    if (this.buffer.length < totalLen) return { kind: "need_more" };

    const body = this.buffer.subarray(rem.nextOffset, totalLen);
    this.buffer = this.buffer.subarray(totalLen);
    const pktType = (firstByte >> 4) & 0x0f;

    if (pktType === 2) {
      // CONNACK
      return {
        kind: "packet",
        packet: {
          type: "CONNACK",
          sessionPresent: (body[0]! & 0x01) !== 0,
          returnCode: body[1] ?? 0,
        },
      };
    }

    if (pktType === 3) {
      // PUBLISH
      const dup = (firstByte & 0x08) !== 0;
      const qos = ((firstByte >> 1) & 0x03) as MqttQos;
      const retain = (firstByte & 0x01) !== 0;
      const topicLen = (body[0]! << 8) | body[1]!;
      let pos = 2;
      const topic = textDecoder.decode(body.subarray(pos, pos + topicLen));
      pos += topicLen;
      let packetId: number | undefined;
      if (qos > 0) {
        packetId = (body[pos]! << 8) | body[pos + 1]!;
        pos += 2;
      }
      if (version === 5) {
        pos = skipMqtt5Props(body, pos);
      }
      return {
        kind: "packet",
        packet: {
          type: "PUBLISH",
          dup,
          qos,
          retain,
          topic,
          packetId,
          payload: body.subarray(pos),
        },
      };
    }

    if (pktType === 4) {
      // PUBACK
      const packetId = (body[0]! << 8) | body[1]!;
      const reasonCode = body.length >= 3 ? body[2] : undefined;
      return { kind: "packet", packet: { type: "PUBACK", packetId, reasonCode } };
    }

    if (pktType === 9) {
      // SUBACK
      const packetId = (body[0]! << 8) | body[1]!;
      const pos = version === 5 ? skipMqtt5Props(body, 2) : 2;
      return {
        kind: "packet",
        packet: {
          type: "SUBACK",
          packetId,
          reasonCodes: Array.from(body.subarray(pos)),
        },
      };
    }

    if (pktType === 13) {
      return { kind: "packet", packet: { type: "PINGRESP" } };
    }

    if (pktType === 14) {
      return {
        kind: "packet",
        packet: { type: "DISCONNECT", reasonCode: body.length >= 1 ? body[0] : undefined },
      };
    }

    return this.pull(version);
  }
}
