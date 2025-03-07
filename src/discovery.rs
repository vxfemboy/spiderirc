use libp2p::PeerId;
use libp2p::swarm::NetworkBehaviour;
// Update the imports to match libp2p 0.55
use libp2p::kad::store::MemoryStore;
use libp2p::kad::{
    Behaviour as KademliaBehaviour,
    Config as KademliaConfig,
    Event as KademliaEvent,
    QueryResult,
};
use std::collections::HashSet;

/// Discovery behavior for finding peers in the network
#[derive(NetworkBehaviour)]
#[behaviour(out_event = "KademliaEvent")]
pub struct DiscoveryBehaviour {
    kademlia: KademliaBehaviour<MemoryStore>,
}

// Separate struct for peer tracking
pub struct PeerTracker {
    peers: HashSet<PeerId>,
}

impl PeerTracker {
    pub fn new() -> Self {
        Self {
            peers: HashSet::new(),
        }
    }

    pub fn add_peer(&mut self, peer: PeerId) {
        self.peers.insert(peer);
    }

    pub fn get_peers(&self) -> &HashSet<PeerId> {
        &self.peers
    }
}

impl DiscoveryBehaviour {
    pub fn new(local_peer_id: PeerId) -> Self {
        let mut config = KademliaConfig::default();
        config.set_query_timeout(std::time::Duration::from_secs(5 * 60));
        
        let store = MemoryStore::new(local_peer_id);
        let kademlia = KademliaBehaviour::with_config(local_peer_id, store, config);
        
        Self {
            kademlia,
        }
    }

    // Extract peer IDs from a Kademlia event
    pub fn process_event(&self, event: &KademliaEvent, tracker: &mut PeerTracker) {
        if let KademliaEvent::OutboundQueryProgressed { result, .. } = event {
            if let QueryResult::GetClosestPeers(Ok(peer_ids)) = result {
                // Update to use the correct field name
                for peer_info in peer_ids.peers.iter() {
                    tracker.add_peer(peer_info.peer_id);
                }
            }
        }
    }
} 

