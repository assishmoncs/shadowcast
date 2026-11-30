/**
 * ShadowCast - Swarm Piece Picker & Parallel Download Scheduler
 */

export interface PeerAvailability {
  peerId: string;
  availableChunks: Set<number>;
}

export interface PieceAssignment {
  peerId: string;
  indices: number[];
}

export class PiecePicker {
  // assetId -> peerId -> Set of chunk indices available on that peer
  private swarmAvailability: Map<string, Map<string, Set<number>>> = new Map();

  // assetId -> chunkIndex -> peerId currently assigned to download this piece
  private activeAssignments: Map<string, Map<number, { peerId: string; assignedAt: number }>> =
    new Map();

  // assetId -> totalChunks known for the asset
  private assetTotalChunks: Map<string, number> = new Map();

  constructor(private readonly assignmentTimeoutMs: number = 6000) {}

  registerPeerChunks(assetId: string, peerId: string, chunkIndices: number[], totalChunks?: number): void {
    if (!this.swarmAvailability.has(assetId)) {
      this.swarmAvailability.set(assetId, new Map());
    }

    if (typeof totalChunks === 'number' && totalChunks > 0) {
      this.assetTotalChunks.set(assetId, totalChunks);
    }

    const peerMap = this.swarmAvailability.get(assetId)!;
    peerMap.set(peerId, new Set(chunkIndices));
  }

  unregisterPeer(peerId: string, onlyAssetId?: string): Map<string, number[]> {
    const unassignedPerAsset: Map<string, number[]> = new Map();

    // Clean up availability
    for (const [assetId, peerMap] of this.swarmAvailability) {
      if (onlyAssetId === undefined || onlyAssetId === assetId) peerMap.delete(peerId);
    }

    // Identify chunks that were assigned to the disconnected peer
    for (const [assetId, assignments] of this.activeAssignments.entries()) {
      if (onlyAssetId !== undefined && onlyAssetId !== assetId) continue;
      const reassignList: number[] = [];
      for (const [chunkIdx, info] of assignments.entries()) {
        if (info.peerId === peerId) {
          reassignList.push(chunkIdx);
          assignments.delete(chunkIdx);
        }
      }
      if (reassignList.length > 0) {
        unassignedPerAsset.set(assetId, reassignList);
      }
    }

    return unassignedPerAsset;
  }

  planPieceRequests(
    assetId: string,
    totalChunks: number,
    alreadyReceived: Set<number>,
    availablePeers: string[]
  ): PieceAssignment[] {
    if (totalChunks <= 0 || availablePeers.length === 0) {
      return [];
    }

    this.assetTotalChunks.set(assetId, totalChunks);
    const peerMap = this.swarmAvailability.get(assetId);
    const validPeers = new Set(availablePeers.filter((pid) => !peerMap || peerMap.has(pid)));

    if (validPeers.size === 0) {
      return [];
    }

    if (!this.activeAssignments.has(assetId)) {
      this.activeAssignments.set(assetId, new Map());
    }
    const assignmentsMap = this.activeAssignments.get(assetId)!;

    // Determine chunks still needing download
    const neededChunks = new Map<number, string | undefined>();
    const now = performance.now();
    for (let i = 0; i < totalChunks; i++) {
      if (alreadyReceived.has(i)) {
        assignmentsMap.delete(i);
        continue;
      }

      const current = assignmentsMap.get(i);
      // If unassigned, assigned to a disconnected peer, or timed out, schedule it
      if (
        !current ||
        !validPeers.has(current.peerId) ||
        (peerMap && !peerMap.get(current.peerId)?.has(i)) ||
        now - current.assignedAt >= this.assignmentTimeoutMs
      ) {
        assignmentsMap.delete(i);
        neededChunks.set(i, current?.peerId);
      }
    }

    if (neededChunks.size === 0) {
      return [];
    }

    // Track current load per peer to distribute pieces evenly across capable peers
    const result: Map<string, number[]> = new Map();
    const peerLoad: Map<string, number> = new Map();
    for (const pid of validPeers) {
      result.set(pid, []);
      peerLoad.set(pid, 0);
    }

    for (const [, info] of assignmentsMap.entries()) {
      if (peerLoad.has(info.peerId)) {
        peerLoad.set(info.peerId, peerLoad.get(info.peerId)! + 1);
      }
    }

    for (const [chunkIdx, previousPeer] of neededChunks) {
      // Prefer another capable peer when an assignment expired.
      let chosenPeer: string | undefined;
      let minLoad = Infinity;
      for (const candidate of validPeers) {
        if (peerMap && !peerMap.get(candidate)?.has(chunkIdx)) continue;
        if (candidate === previousPeer) continue;
        const load = peerLoad.get(candidate)!;
        if (load < minLoad) {
          minLoad = load;
          chosenPeer = candidate;
        }
      }
      if (chosenPeer === undefined && previousPeer !== undefined && validPeers.has(previousPeer) &&
          (!peerMap || peerMap.get(previousPeer)?.has(chunkIdx))) {
        chosenPeer = previousPeer;
        minLoad = peerLoad.get(previousPeer)!;
      }
      if (chosenPeer === undefined) continue;

      result.get(chosenPeer)!.push(chunkIdx);
      peerLoad.set(chosenPeer, minLoad + 1);
      assignmentsMap.set(chunkIdx, { peerId: chosenPeer, assignedAt: now });
    }

    const assignments: PieceAssignment[] = [];
    for (const [peerId, indices] of result.entries()) {
      if (indices.length > 0) {
        assignments.push({ peerId, indices });
      }
    }

    return assignments;
  }

  getTotalChunks(assetId: string): number | undefined {
    return this.assetTotalChunks.get(assetId);
  }

  markChunkCompleted(assetId: string, chunkIndex: number): void {
    const assignmentsMap = this.activeAssignments.get(assetId);
    if (assignmentsMap) {
      assignmentsMap.delete(chunkIndex);
    }
  }

  clearAsset(assetId: string): void {
    this.swarmAvailability.delete(assetId);
    this.activeAssignments.delete(assetId);
    this.assetTotalChunks.delete(assetId);
  }

  clear(): void {
    this.swarmAvailability.clear();
    this.activeAssignments.clear();
    this.assetTotalChunks.clear();
  }
}
