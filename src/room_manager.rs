use std::{collections::{HashMap, HashSet}, hash::Hash};

use snowflake::ProcessUniqueId;
use tokio::sync::mpsc::Sender;

pub struct User {
    pub tx: Sender<String>,
}

pub struct RoomManager {
    pub clients: HashMap<ProcessUniqueId, User>,
    pub subscriptions: HashMap<String, HashSet<ProcessUniqueId>>
}

impl RoomManager {
    pub fn new() -> Self {
        Self {
            clients: HashMap::new(),
            subscriptions: HashMap::new()
        }
    }
    pub async fn broadcast(&self, room_id: String, message: String) {
        let subscriptions = self.subscriptions.get(&room_id);
        if let Some(subscriptions) = subscriptions {
            for client_id in subscriptions {
                let _ = self.clients.get(client_id).unwrap().tx.send(message.clone()).await;
            }
        }
    }
}