use crate::controller::ws_controller;
use axum::routing::get;
use axum::Router;
use std::net::SocketAddr;

mod config;
mod controller;
mod util;

#[tokio::main]
async fn main() {
    let app_state = config::init::init().await;

    let app = configure_routes()
        .with_state(app_state)
        .into_make_service_with_connect_info::<SocketAddr>();

    let server_ip = std::env::var("SERVER_IP").unwrap_or_else(|_| "0.0.0.0".to_string());
    let server_port = std::env::var("SERVER_PORT").unwrap_or_else(|_| "3000".to_string());
    let bind_address = format!("{server_ip}:{server_port}");

    let listener = tokio::net::TcpListener::bind(bind_address.clone())
        .await
        .unwrap();
    tracing::info!("Listening on http://{bind_address}");
    axum::serve(listener, app).await.unwrap();
}

#[rustfmt::skip]
fn configure_routes() -> Router<config::state::AppState> {
    Router::new()
        .route("/v1/ws", get(ws_controller::ws_handler))
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use base64::Engine;
    use flash_share::webrtc::signaling::{
        ClientInfoWithoutId, WsClientMessage, WsClientSdpMessage, WsServerMessage,
        WsServerSdpMessage,
    };
    use futures_util::{SinkExt, StreamExt};
    use std::time::Duration;
    use tokio_tungstenite::{connect_async, tungstenite::Message};
    use uuid::Uuid;

    type Ws = tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >;

    /// Starts the real routes on an ephemeral port; returns the ws base URL.
    async fn start_server() -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = configure_routes()
            .with_state(config::state::AppState::new())
            .into_make_service_with_connect_info::<SocketAddr>();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        format!("ws://{addr}/v1/ws")
    }

    async fn connect(url: &str, alias: &str) -> Ws {
        let info = ClientInfoWithoutId {
            alias: alias.to_string(),
            version: "1.0".to_string(),
            device_model: None,
            device_type: None,
            token: format!("token-{alias}"),
        };
        let d = URL_SAFE_NO_PAD.encode(serde_json::to_string(&info).unwrap());
        let (ws, _) = connect_async(format!("{url}?d={d}")).await.unwrap();
        ws
    }

    async fn recv(ws: &mut Ws) -> WsServerMessage {
        let msg = tokio::time::timeout(Duration::from_secs(5), ws.next())
            .await
            .expect("timed out waiting for a server message")
            .expect("connection closed while waiting for a message")
            .expect("websocket error");
        match msg {
            Message::Text(text) => serde_json::from_str(&text).expect("valid server message"),
            other => panic!("expected a text message, got {other:?}"),
        }
    }

    async fn send(ws: &mut Ws, message: &WsClientMessage) {
        let text = serde_json::to_string(message).unwrap();
        ws.send(Message::Text(text.into())).await.unwrap();
    }

    fn info(alias: &str) -> ClientInfoWithoutId {
        ClientInfoWithoutId {
            alias: alias.to_string(),
            version: "1.0".to_string(),
            device_model: None,
            device_type: None,
            token: format!("token-{alias}"),
        }
    }

    #[tokio::test]
    async fn peers_get_hello_join_update_offer_and_left() {
        let url = start_server().await;

        // Alice connects into an empty room.
        let mut alice = connect(&url, "Alice").await;
        let hello = recv(&mut alice).await;
        let WsServerMessage::Hello {
            client: alice_info,
            peers,
        } = &hello
        else {
            panic!("expected hello, got {hello:?}");
        };
        assert!(peers.is_empty());
        let alice_id = alice_info.id;

        // Bob joins: Alice is notified, Bob learns about Alice.
        let mut bob = connect(&url, "Bob").await;
        let join = recv(&mut alice).await;
        let WsServerMessage::Join { peer: bob_info } = &join else {
            panic!("expected join, got {join:?}");
        };
        assert_eq!(bob_info.alias, "Bob");
        let bob_id = bob_info.id;

        let hello_bob = recv(&mut bob).await;
        let WsServerMessage::Hello {
            client: bob_hello,
            peers,
        } = &hello_bob
        else {
            panic!("expected hello, got {hello_bob:?}");
        };
        assert_eq!(bob_hello.id, bob_id);
        assert_eq!(peers.len(), 1);
        assert_eq!(peers[0].id, alice_id);
        assert_eq!(peers[0].alias, "Alice");

        // Bob updates his alias; Alice receives the update.
        send(&mut bob, &WsClientMessage::Update { info: info("Bobby") }).await;
        let update = recv(&mut alice).await;
        let WsServerMessage::Update { peer } = &update else {
            panic!("expected update, got {update:?}");
        };
        assert_eq!(peer.id, bob_id);
        assert_eq!(peer.alias, "Bobby");

        // Alice sends an SDP offer addressed to Bob.
        let session_id = Uuid::new_v4().to_string();
        send(
            &mut alice,
            &WsClientMessage::Offer(WsClientSdpMessage {
                session_id: session_id.clone(),
                target: bob_id,
                sdp: "compressed-sdp-offer".to_string(),
            }),
        )
        .await;
        let offer = recv(&mut bob).await;
        let WsServerMessage::Offer(WsServerSdpMessage {
            peer: from,
            session_id: got_session,
            sdp,
        }) = &offer
        else {
            panic!("expected offer, got {offer:?}");
        };
        assert_eq!(from.id, alice_id);
        assert_eq!(got_session, &session_id);
        assert_eq!(sdp, "compressed-sdp-offer");

        // Bob answers back to Alice.
        let answer_session = Uuid::new_v4().to_string();
        send(
            &mut bob,
            &WsClientMessage::Answer(WsClientSdpMessage {
                session_id: answer_session.clone(),
                target: alice_id,
                sdp: "compressed-sdp-answer".to_string(),
            }),
        )
        .await;
        let answer = recv(&mut alice).await;
        let WsServerMessage::Answer(WsServerSdpMessage {
            peer: from,
            session_id: got_session,
            sdp,
        }) = &answer
        else {
            panic!("expected answer, got {answer:?}");
        };
        assert_eq!(from.id, bob_id);
        assert_eq!(got_session, &answer_session);
        assert_eq!(sdp, "compressed-sdp-answer");

        // Bob disconnects; Alice is told who left.
        drop(bob);
        let left = recv(&mut alice).await;
        let WsServerMessage::Left { peer_id } = &left else {
            panic!("expected left, got {left:?}");
        };
        assert_eq!(peer_id, &bob_id);
    }

    #[tokio::test]
    async fn malformed_register_query_is_rejected() {
        let url = start_server().await;
        // Valid base64 that is not a JSON ClientInfo.
        let d = URL_SAFE_NO_PAD.encode("not json");
        let err = connect_async(format!("{url}?d={d}"))
            .await
            .expect_err("malformed register payload must be rejected");
        assert!(
            err.to_string().contains("400"),
            "expected a 400 response, got: {err}"
        );
    }
}
