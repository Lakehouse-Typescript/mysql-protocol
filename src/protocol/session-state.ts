import { BufferReader } from './codec.js';

/** What the server reports about its session after a statement changed it. */
export interface SessionChanges {
  /** System variables with their new values. */
  readonly variables: ReadonlyMap<string, string>;
  /** The new default database, when it changed. */
  readonly database: string | undefined;
}

const systemVariables = 0x00;
const schema = 0x01;

/** Reads the session tracking data of an OK packet. Kinds of changes that this package does not use are skipped. */
export function readSessionChanges(state: Buffer): SessionChanges {
  const variables = new Map<string, string>();
  let database: string | undefined;
  const reader = new BufferReader(state);
  while (reader.remaining > 0) {
    const type = reader.readUInt8();
    const change = new BufferReader(reader.readLengthEncodedBytes(reader.remaining) ?? Buffer.alloc(0));
    if (type === systemVariables) {
      while (change.remaining > 0) {
        const name = change.readLengthEncodedString() ?? '';
        variables.set(name, change.readLengthEncodedString() ?? '');
      }
    } else if (type === schema) {
      database = change.readLengthEncodedString() ?? '';
    }
  }
  return { variables, database };
}
