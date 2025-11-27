use std::sync::Arc;

use actix_web::{App, HttpRequest, HttpServer, rt, web};
use actix_ws::Message;
use futures_util::lock::Mutex;
use snowflake::ProcessUniqueId;
use redis_async::client::connec::RespConnection;
use tokio::sync::mpsc;

use crate::{room_manager::{RoomManager, User}};
pub mod room_manager;
pub mod messages;

async fn ws_handler(request: HttpRequest, pubsub_con: web::Data<Arc<Mutex<>>>, body: web::Payload, room_manager: web::Data<Arc<Mutex<RoomManager>>>) -> Result<actix_web::HttpResponse, actix_web::error::Error> {
    let (response, mut session, mut stream) = actix_ws::handle(&request, body).unwrap();
    let (tx, mut rx) = mpsc::channel::<String>(32);
    let mut session_clone = session.clone();
    let id = ProcessUniqueId::new();

    room_manager.lock().await.clients.insert(id, User {
        tx
    });

    rt::spawn(async move {
        while let Some(message) = stream.recv().await {
            match message.unwrap() {
                Message::Ping(data) => {
                    let _ = session_clone.pong(&data).await;
                }
                Message::Text(message) => {
                    let message: Result<messages::Message, serde_json::Error> = serde_json::from_slice(&message.as_bytes());
                    if let Ok(message) = message {
                        match message {
                            messages::Message::JoinRoom(room_id) => {
                                let mut room_manager = room_manager.lock().await;
                                room_manager.subscriptions.entry(room_id).or_default().insert(id);
                                if room_manager.subscriptions.entry(room_id).or_default().len() == 1 {
                                    pubsub_con.subscribe(room_id);
                                }
                            }
                            messages::Message::LeaveRoom(room_id) => {
                                let mut room_manager = room_manager.lock().await;
                                room_manager.subscriptions.entry(room_id).or_default().remove(&id);
                                if room_manager.subscriptions.entry(room_id).or_default().len() == 0 {
                                    pubsub_con.unsubscribe(room_id);
                                }
                            }
                            messages::Message::Message(room_message) => {
                                let room_manager = room_manager.lock().await;
                                room_manager.broadcast(room_message.room_id, room_message.message).await;
                                let pubsub_message = PubsubMessage {
                                    room_id: room_message.room_id,
                                    message: room_message.message
                                };
                                pubsub_con.publish(room_message.room_id, format!("{:?}", pubsub_message)).await;

                            }
                        }
                    }
                }
                _ => {

                }
            }
        }
    });

    rt::spawn(async move {
        while let Some(message) = rx.recv().await {
            let _ = session.text(message).await;
        }
    });

    Ok(response)

}

#[derive(Serialize, Deserialize)]
struct PubsubMessage {
    room_id: String,
    message: String
}

#[actix_web::main]
async fn main() {
    let room_manager = Arc::new(Mutex::new(RoomManager::new()));
    let client = Client::open("redis://127.0.0.1/")?;
    let mut con = client.get_async_connection().await.unwrap();
    let mut pubsub_con = Arc::new(Mutex::new(client.get_async_connection().await.unwrap().into_pubsub()));

    rt::spawn(async {
        loop {
            let msg = pubsub_con.on_message().await?;
            let payload: String = msg.get_payload()?;
            let pubsub_message: Result<PubsubMessage, serde_json::error::Error> = serde_json::from_string(payload);
            match pubsub_message {
                Ok(message) => {
                    room_manager.lock().await.unwrap().broadcast(message.room_id, message.message).await ;
                }
            }
            println!("Received message: {}", payload);
        }
    });

    let _ = HttpServer::new(move || {
        App::new()
            .route("/ws", web::get().to(ws_handler))
            .app_data(web::Data::new(room_manager.clone()))
            .app_data(web::Data::new(pubsub_con.clone()))
    })
    .bind("0.0.0.0:3001")
    .unwrap()
    .run()
    .await;

}