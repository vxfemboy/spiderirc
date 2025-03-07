use serde::{Deserialize, Serialize};

// Different message types for future expansion
#[derive(Serialize, Deserialize, Debug, Clone)]
pub enum MessageType {
    Chat,
    Join,
    Leave,
    ChannelInfo,
    PrivateMessage,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct Message {
    pub message_type: MessageType,
    pub sender: String,
    pub channel: Option<String>,
    pub recipient: Option<String>,
    pub content: String,
    pub timestamp: i64,
} 