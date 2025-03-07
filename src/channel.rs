use libp2p::floodsub::Topic;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct Channel {
    pub name: String,
    pub description: String,
    pub creator: String,
    pub created_at: i64,
}

#[derive(Debug)]
pub struct ChannelStore {
    channels: HashMap<Topic, Channel>,
}

impl ChannelStore {
    pub fn new() -> Self {
        Self {
            channels: HashMap::new(),
        }
    }
    
    pub fn add_channel(&mut self, topic: Topic, channel: Channel) {
        self.channels.insert(topic, channel);
    }
    
    pub fn get_channel(&self, topic: &Topic) -> Option<&Channel> {
        self.channels.get(topic)
    }
    
    pub fn list_channels(&self) -> Vec<(&Topic, &Channel)> {
        self.channels.iter().collect()
    }
} 