export enum MySqlCapability {
  LongPassword = 0x0000_0001,
  FoundRows = 0x0000_0002,
  LongFlag = 0x0000_0004,
  ConnectWithDb = 0x0000_0008,
  NoSchema = 0x0000_0010,
  Compress = 0x0000_0020,
  Odbc = 0x0000_0040,
  LocalFiles = 0x0000_0080,
  IgnoreSpace = 0x0000_0100,
  Protocol41 = 0x0000_0200,
  Interactive = 0x0000_0400,
  Ssl = 0x0000_0800,
  IgnoreSigpipe = 0x0000_1000,
  Transactions = 0x0000_2000,
  Reserved = 0x0000_4000,
  SecureConnection = 0x0000_8000,
  MultiStatements = 0x0001_0000,
  MultiResults = 0x0002_0000,
  PsMultiResults = 0x0004_0000,
  PluginAuth = 0x0008_0000,
  ConnectAttrs = 0x0010_0000,
  PluginAuthLenencClientData = 0x0020_0000,
  CanHandleExpiredPasswords = 0x0040_0000,
  SessionTrack = 0x0080_0000,
  DeprecateEof = 0x0100_0000,
  OptionalResultsetMetadata = 0x0200_0000,
  ZstdCompressionAlgorithm = 0x0400_0000,
  QueryAttributes = 0x0800_0000,
  MultiFactorAuthentication = 0x1000_0000,
  CapabilityExtension = 0x2000_0000,
  SslVerifyServerCertificate = 0x4000_0000,
  RememberOptions = 0x8000_0000,
}

export function hasCapability(capabilities: number, capability: MySqlCapability): boolean {
  return ((capabilities >>> 0) & (capability >>> 0)) !== 0;
}

export function combineCapabilities(...capabilities: readonly MySqlCapability[]): number {
  return capabilities.reduce((combined, capability) => (combined | capability) >>> 0, 0);
}
