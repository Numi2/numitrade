import { Contract, JsonRpcProvider, Signer, keccak256, toUtf8Bytes, toBeHex } from "ethers";

const CALL_MASK = 1n;
const STRIKE_SHIFT = 1n;
const EXPIRY_SHIFT = 65n;
const UNDERLYING_SHIFT = 129n;
const UNDERLYING_MASK = (1n << 96n) - 1n; // lower 96 bits

export type OptionSeries = {
  underlying: `0x${string}`; // bytes32 but only lower 96 bits are used
  expiry: bigint;
  strike: bigint; // price * 1e8
  isCall: boolean;
};

export type OptionSeriesInput = {
  underlying: `0x${string}` | string;
  expiry: bigint | number;
  strike: bigint | number;
  isCall: boolean;
};

const PRODUCT_REGISTRY_ABI = [
  "function series(uint256) view returns (bytes32 underlying, uint64 expiry, uint64 strike, bool isCall)",
  "function seriesExists(uint256) view returns (bool)",
  "function getSeriesForUnderlying(bytes32) view returns (uint256[])"
] as const;

export function symbolToKey(symbol: string): `0x${string}` {
  const hash = keccak256(toUtf8Bytes(symbol));
  const hashBig = BigInt(hash);
  const lower96 = hashBig & UNDERLYING_MASK;
  // return as bytes32 (left-padded)
  return toBeHex(lower96, 32) as `0x${string}`;
}

export function encodeOptionId(series: OptionSeriesInput): bigint {
  const expiry = BigInt(series.expiry);
  const strike = BigInt(series.strike);
  const underlyingBig = BigInt(series.underlying);
  const optionId =
    (underlyingBig << UNDERLYING_SHIFT) |
    (expiry << EXPIRY_SHIFT) |
    (strike << STRIKE_SHIFT) |
    (series.isCall ? CALL_MASK : 0n);
  return optionId;
}

export function decodeOptionId(optionId: bigint): OptionSeries {
  const isCall = (optionId & CALL_MASK) === CALL_MASK;
  const strike = (optionId >> STRIKE_SHIFT) & ((1n << 64n) - 1n);
  const expiry = (optionId >> EXPIRY_SHIFT) & ((1n << 64n) - 1n);
  const underlying96 = (optionId >> UNDERLYING_SHIFT) & UNDERLYING_MASK;
  const underlying = toBeHex(underlying96, 32) as `0x${string}`;
  return { underlying, expiry, strike, isCall };
}

export function buildProductRegistry(address: string, signerOrProvider: Signer | JsonRpcProvider) {
  return new Contract(address, PRODUCT_REGISTRY_ABI, signerOrProvider);
}

export async function getSeriesMetadata(
  registry: ReturnType<typeof buildProductRegistry>,
  optionId: bigint | number
): Promise<OptionSeries> {
  const raw = await registry.series(optionId);
  return {
    underlying: raw.underlying,
    expiry: BigInt(raw.expiry),
    strike: BigInt(raw.strike),
    isCall: Boolean(raw.isCall)
  };
}

export async function listSeriesForSymbol(
  registry: ReturnType<typeof buildProductRegistry>,
  symbol: string
): Promise<{ optionId: bigint; series: OptionSeries }[]> {
  const key = symbolToKey(symbol);
  const ids: bigint[] = (await registry.getSeriesForUnderlying(key)).map((x: any) => BigInt(x));
  const out: { optionId: bigint; series: OptionSeries }[] = [];
  for (const id of ids) {
    const meta = await getSeriesMetadata(registry, id);
    out.push({ optionId: id, series: meta });
  }
  return out;
}

export function optionIdToHex(optionId: bigint): `0x${string}` {
  return toBeHex(optionId, 32) as `0x${string}`;
}

export function optionIdFromHex(hex: string): bigint {
  return BigInt(hex);
}

export function formatSeries(series: OptionSeries) {
  return {
    underlying: series.underlying,
    expiry: Number(series.expiry),
    strike: Number(series.strike) / 1e8,
    isCall: series.isCall
  };
}

