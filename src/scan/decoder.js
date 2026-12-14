import { Interface, getAddress } from 'ethers';
import { fromHex } from '../hex.js';

export const APPROVAL_TOPIC = '0x8c5be1e5ebec7d5bd14f71427d1e84f3dd0314c0f7b2291e5b200ac8c7c3b925';

const APPROVAL_IFACE = new Interface([
  'event Approval(address indexed owner, address indexed spender, uint256 value)',
]);

export function decodeApprovalLog(log, meta = {}) {
  if (!log || log.removed === true) return null;
  const topics = log.topics;
  if (!Array.isArray(topics) || topics.length < 3) return null;
  if (String(topics[0]).toLowerCase() !== APPROVAL_TOPIC) return null;

  let parsed;
  try {
    parsed = APPROVAL_IFACE.parseLog({
      topics: [...topics],
      data: log.data,
    });
  } catch {
    return null;
  }
  if (!parsed) return null;

  let token;
  try {
    token = getAddress(log.address);
  } catch {
    return null;
  }
  if (meta.address && token.toLowerCase() !== String(meta.address).toLowerCase()) return null;
  if (log.blockNumber == null || log.transactionHash == null || log.logIndex == null) return null;

  let blockNumber;
  let logIndex;
  try {
    blockNumber = fromHex(log.blockNumber);
    logIndex = fromHex(log.logIndex);
  } catch {
    return null;
  }

  return {
    chainId: meta.chainId ?? 56,
    token,
    symbol: meta.symbol ?? null,
    name: meta.name ?? null,
    owner: parsed.args.owner,
    spender: parsed.args.spender,
    value: parsed.args.value.toString(10),
    blockNumber,
    blockHash: log.blockHash ? String(log.blockHash).toLowerCase() : null,
    transactionHash: String(log.transactionHash).toLowerCase(),
    logIndex,
    timestamp: null,
  };
}
