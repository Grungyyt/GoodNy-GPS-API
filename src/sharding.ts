/**
 * Répartition déterministe : le même identifiant tombe toujours sur le même
 * serveur Neon. FNV-1a 32 bits donne une distribution homogène entre les shards.
 */
export function shardIndexForKey(key: string, shardCount: number): number {
  if (!Number.isInteger(shardCount) || shardCount <= 0) {
    throw new RangeError('shardCount doit être un entier strictement positif.');
  }
  let hash = 0x811c9dc5;
  for (let index = 0; index < key.length; index += 1) {
    hash ^= key.charCodeAt(index);
    hash = Math.imul(hash, 0x01000193);
  }
  return (hash >>> 0) % shardCount;
}
