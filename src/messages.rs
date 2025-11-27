use serde::{Serialize, Deserialize};

#[derive(Serialize, Deserialize)]
pub struct RoomMessage {
    pub room_id: String,
    pub message: String
}

#[derive(Serialize, Deserialize)]
pub enum Message {
    JoinRoom(String),
    LeaveRoom(String),
    Message(RoomMessage)
}