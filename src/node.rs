use libp2p::PeerId;
use libp2p::floodsub::Topic;
use std::collections::HashMap;

#[derive(Debug, Clone)]
pub struct Peer {
    pub peer_id: PeerId,
    pub username: String,
    pub connected_at: i64,
    pub channels: Vec<Topic>,
}

#[derive(Debug)]
pub struct PeerStore {
    peers: HashMap<PeerId, Peer>,
}

impl PeerStore {
    pub fn new() -> Self {
        Self {
            peers: HashMap::new(),
        }
    }
    
    pub fn add_peer(&mut self, peer: Peer) {
        self.peers.insert(peer.peer_id, peer);
    }
    
    pub fn get_peer(&self, peer_id: &PeerId) -> Option<&Peer> {
        self.peers.get(peer_id)
    }
    
    pub fn remove_peer(&mut self, peer_id: &PeerId) -> Option<Peer> {
        self.peers.remove(peer_id)
    }
    
    pub fn list_peers(&self) -> Vec<&Peer> {
        self.peers.values().collect()
    }
} 