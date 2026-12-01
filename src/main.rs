//! heating-bot: Home Assistant → MQTT (built-in broker) or HTTP POST →
//! (encrypted) Matrix group chat.

mod broker;
mod config;
mod http;
mod intake;
mod message;
mod slots;

use std::{
    sync::{Arc, Mutex},
    time::{Duration, SystemTime},
};

use anyhow::{bail, Result};
use mxbot_common::{
    command::{Commands, Spec},
    dispatch::{Command, Event, InboundBuilder, Rooms},
    format::Message,
    matrix_sdk::{
        ruma::{OwnedEventId, OwnedRoomId, TransactionId},
        Client, Room, RoomState,
    },
    outbox::{json::JsonStore, Outbox, Outgoing, Policy},
    persist::{IfDamaged, JsonFile, NotSaved},
    send::{self, SendKey},
    supervise::{report, supervise, Alive},
    Bot,
};
use tokio::sync::mpsc;
use tracing::{error, info, warn};

use config::{Config, HeatingConfig};
use intake::{Incoming, SharedStatus, Source, Status};
use slots::{Rules, Shown, Slots};

/// How often messages whose time ran out are looked for.
const EXPIRY_CHECK: Duration = Duration::from_secs(60);
/// How often the outbox is looked at without a new message (a row waiting for the
/// homeserver, or for the room).
const OUTBOX_CHECK: Duration = Duration::from_secs(30);
/// A message not posted within this time is given up: news about the heating is stale by
/// then.
const STALE_AFTER: Duration = Duration::from_secs(24 * 3600);

const ADMIN_HELP: &str = "🔥 !heating status: broker, endpoint and counters";

#[tokio::main]
async fn main() -> Result<()> {
    mxbot_common::health::check_if_asked();
    mxbot_common::logging::init("heating_bot");

    let mut config: Config =
        mxbot_common::config::load_toml(&mxbot_common::config::config_path_from_args())?;
    if config.mqtt.enabled {
        config.mqtt.apply_env_overrides();
        config.mqtt.validate()?;
    }
    if config.http.enabled {
        config.http.apply_env_overrides();
        config.http.validate()?;
    }
    if !config.mqtt.enabled && !config.http.enabled {
        bail!("Both [mqtt] and [http] are disabled. Enable at least one");
    }
    let room_id = mxbot_common::rooms::parse_room_id("[heating] room_id", &config.heating.room_id)?;
    let rules = Rules::from_config(&config.heating.replace)?;
    let store_path = mxbot_common::config::store_path_from_env();
    // A damaged file stops the start: the bot would leave old messages behind.
    let slots: JsonFile<Slots> =
        JsonFile::open(store_path.join("heating-messages.json"), IfDamaged::Fail).await?;
    // Messages still to post, kept across a restart (and a homeserver that is away).
    let outbox = Outbox::new(
        "heating posts",
        JsonStore::open(store_path.join("heating-outbox.json"))?,
    )
    .with_policy(Policy {
        max_age: Some(STALE_AFTER),
        ..Policy::default()
    });

    let bot = Bot::builder("heating-bot", env!("CARGO_PKG_VERSION"))
        .admin_help(ADMIN_HELP)
        .start(&config.matrix, &config.security)
        .await?;

    let status: SharedStatus = Arc::new(Mutex::new(Status {
        places_shown: rules.as_ref().map(|_| slots.read(Slots::len)),
        ..Status::default()
    }));
    inbound(&bot, room_id.clone(), Arc::clone(&status))
        .start()
        .await?;

    info!("Starting Matrix sync...");
    bot.initial_sync().await;
    if bot.client.get_room(&room_id).map(|room| room.state()) != Some(RoomState::Joined) {
        warn!(%room_id, "The bot is not in the configured room yet: invite it there");
    }
    // A post a stop interrupted goes again, with its transaction ID (posted once).
    outbox.reconcile().await?;

    // Intake only starts after the first sync, so the room is known.
    let (tx, rx) = mpsc::channel(100);
    if config.mqtt.enabled {
        broker::start(&config.mqtt, tx.clone(), Arc::clone(&status))?;
    }
    if config.http.enabled {
        http::start(&config.http, tx, Arc::clone(&status)).await?;
    }
    let forwarder = Forwarder {
        client: bot.client.clone(),
        room_id,
        heating: config.heating,
        status,
        rules,
        slots,
        // For the status file: each message posted or failed.
        posts: report("message posts"),
        outbox,
    };
    supervise("message forwarder", forwarder.run(rx));

    bot.run().await
}

/// Posts every MQTT and HTTP message into the configured room, keeping one
/// message per place (see [`slots`]). A message goes through the outbox: kept on disk until
/// it is posted, so a homeserver that is away, or a restart of the bot, loses nothing.
struct Forwarder {
    client: Client,
    room_id: OwnedRoomId,
    heating: HeatingConfig,
    status: SharedStatus,
    rules: Option<Rules>,
    slots: JsonFile<Slots>,
    posts: Alive,
    outbox: Outbox<JsonStore>,
}

impl Forwarder {
    async fn run(mut self, mut rx: mpsc::Receiver<Incoming>) {
        let mut expiry = tokio::time::interval(EXPIRY_CHECK);
        let outbox = self.outbox.clone();
        self.deliver().await;
        loop {
            tokio::select! {
                incoming = rx.recv() => match incoming {
                    Some(incoming) => self.forward(incoming).await,
                    None => return,
                },
                () = outbox.wait(OUTBOX_CHECK) => self.deliver().await,
                _ = expiry.tick() => self.expire().await,
            }
        }
    }

    fn room(&self) -> Option<Room> {
        self.client
            .get_room(&self.room_id)
            .filter(|room| room.state() == RoomState::Joined)
    }

    /// Queue `incoming` and post what is due.
    async fn forward(&mut self, incoming: Incoming) {
        self.queue(incoming).await;
        self.deliver().await;
    }

    /// `incoming` into the outbox (its text kept with it, for [`Self::replace`] once posted).
    async fn queue(&mut self, incoming: Incoming) {
        let source = &incoming.source;
        let prefix = match source {
            Source::Mqtt(topic) if self.heating.show_topic => Some(topic.as_str()),
            _ => None,
        };
        let (Some(text), Some(message)) = (
            message::render(&incoming.payload, prefix),
            message::message(&incoming.payload, prefix),
        ) else {
            warn!(%source, "Skipping empty or non-UTF-8 message");
            return;
        };
        // every payload is its own post: a random dedup key
        let outgoing = Outgoing::new(TransactionId::new().to_string(), &self.room_id, &message)
            .meta(serde_json::json!({ "source": source.to_string(), "text": text }));
        if let Err(e) = self.outbox.enqueue(outgoing).await {
            error!(%source, "Could not keep the message to post: {e:#}");
            self.posts
                .failed(format!("keeping a message failed: {e:#}"));
            self.status.lock().expect("status lock poisoned").failed += 1;
        }
    }

    /// Post what is due; a post that waits (the homeserver is away, the bot is not in the
    /// room yet) stays in the outbox and is tried again.
    async fn deliver(&mut self) {
        let round = match self.outbox.deliver(&self.client).await {
            Ok(round) => round,
            Err(e) => {
                error!("The outbox could not be read: {e:#}");
                self.posts
                    .failed(format!("reading the outbox failed: {e:#}"));
                return;
            }
        };
        for (row, event_id) in &round.sent {
            let source = row.meta["source"].as_str().unwrap_or("?");
            info!(%source, %event_id, "Posted message");
            self.posts.ok();
            self.status.lock().expect("status lock poisoned").posted += 1;
            if let (Some(room), Some(text)) = (self.room(), row.meta["text"].as_str()) {
                self.replace(&room, text, event_id).await;
            }
        }
        for row in &round.failed {
            let reason = row.last_error.as_deref().unwrap_or("unknown");
            error!(room_id = %row.room, "Failed to post message: {reason}");
            self.posts
                .failed(format!("posting a message failed: {reason}"));
            self.status.lock().expect("status lock poisoned").failed += 1;
        }
        if let Some(reason) = round.error {
            self.posts
                .unavailable(format!("{} message(s) wait: {reason}", round.waiting));
        }
    }

    /// `event_id` (just posted, `text`) now shows its place: the message
    /// before about it goes. Posted first, deleted second: if posting
    /// fails, the old message stays.
    async fn replace(&mut self, room: &Room, text: &str, event_id: &OwnedEventId) {
        let Some(rules) = &self.rules else {
            return;
        };
        let Some(place) = rules.key(text) else {
            return;
        };
        let shown = Shown {
            event_id: event_id.to_string(),
            expires_at: rules.expires_at(text, SystemTime::now()),
        };
        self.slots
            .change(|slots| slots.show(place, shown))
            .await
            .unwrap_or_else(NotSaved::logged);
        self.delete_pending(room).await;
        self.count_shown();
    }

    /// Delete the all-clear messages whose time ran out, and what could not be deleted before.
    async fn expire(&mut self) {
        let now = SystemTime::now();
        let expired = self
            .slots
            .change(|slots| slots.take_expired(now))
            .await
            .unwrap_or_else(NotSaved::logged);
        if expired.is_empty() && self.slots.read(Slots::to_delete).is_empty() {
            return;
        }
        if let Some(room) = self.room() {
            self.delete_pending(&room).await;
        }
        self.count_shown();
    }

    /// Delete the messages still to delete; each stays in the list until its deletion went
    /// through, and is tried again at the next expiry check.
    async fn delete_pending(&mut self, room: &Room) {
        let mut done = Vec::new();
        for event_id in self.slots.read(Slots::to_delete) {
            if delete(room, &event_id).await {
                done.push(event_id);
            }
        }
        if !done.is_empty() {
            self.slots
                .change(|slots| done.iter().for_each(|id| slots.deleted(id)))
                .await
                .unwrap_or_else(NotSaved::logged);
        }
    }

    fn count_shown(&self) {
        self.status
            .lock()
            .expect("status lock poisoned")
            .places_shown = Some(self.slots.read(Slots::len));
    }
}

/// Delete one of the bot's messages: whether it is done with (deleted, gone already, or
/// refused for good). A failure the server may get over is not: it is tried again later.
async fn delete(room: &Room, event_id: &str) -> bool {
    let Ok(event_id) = OwnedEventId::try_from(event_id) else {
        return true;
    };
    // one transaction ID per message: a try after a lost answer is the same redaction
    let key = SendKey::new("heating:delete", &event_id);
    match send::redact(room, &event_id, None, &key).await {
        Ok(_) => {
            info!(%event_id, "Deleted the message it replaces");
            true
        }
        Err(e) => {
            let (transient, _) = send::classify_error(&e);
            if transient {
                warn!(%event_id, "Could not delete an old message, trying again later: {e}");
            } else {
                warn!(%event_id, "Could not delete an old message: {e}");
            }
            !transient
        }
    }
}

/// `!heating status`, in the notification room and in the admin direct chats (the console
/// passes an admin's command there whatever the room).
const COMMANDS: Commands = Commands::family(
    "heating",
    &[Spec::new("status", "🔥", "broker, endpoint and counters")],
)
.case_sensitive()
.raw_body();

/// What the bot receives: the answer to `!heating status` (and the admin console, which the
/// pipeline runs).
fn inbound(bot: &Bot, room_id: OwnedRoomId, status: SharedStatus) -> InboundBuilder {
    bot.inbound()
        .commands(COMMANDS)
        .rooms(Rooms::only([room_id]))
        .on_command(move |event: Event, command: Command| {
            let status = Arc::clone(&status);
            async move {
                if command.is("status") && command.rest().is_empty() {
                    let reply = status_message(&status.lock().expect("status lock poisoned"));
                    send::post(&event.room, &reply, &SendKey::fresh())
                        .await
                        .ok();
                }
            }
        })
}

/// The answer to `!heating status`.
fn status_message(status: &Status) -> Message {
    Message::plain(status_text(status)).notice()
}

fn status_text(status: &Status) -> String {
    let last = status
        .last_message_at
        .and_then(|at| SystemTime::now().duration_since(at).ok())
        .map(|ago| format!("{} min ago", ago.as_secs() / 60))
        .unwrap_or_else(|| "never".to_owned());
    let listening = |addr: Option<std::net::SocketAddr>, off: &str| {
        addr.map(|addr| format!("listening on {addr}"))
            .unwrap_or_else(|| off.to_owned())
    };
    let broker = listening(status.mqtt_listen, "disabled");
    let http = listening(status.http_listen, "disabled");
    format!(
        "🔥 heating-bot\n📡 MQTT broker: {broker}\n🌐 HTTP endpoint: {http}\n📨 Messages: {} received, {} posted, {} failed\n🕒 Last message: {last}\n🧹 {}",
        status.received,
        status.posted,
        status.failed,
        match status.places_shown {
            Some(n) => format!("One message per place: {n} in the chat"),
            None => "One message per place: off".to_owned(),
        }
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn status_shows_broker_and_counters() {
        let text = status_text(&Status::default());
        assert!(text.contains("MQTT broker: disabled"));
        assert!(text.contains("HTTP endpoint: disabled"));
        assert!(text.contains("Last message: never"));

        let status = Status {
            mqtt_listen: Some("0.0.0.0:1883".parse().unwrap()),
            http_listen: Some("0.0.0.0:8765".parse().unwrap()),
            received: 3,
            posted: 2,
            failed: 1,
            last_message_at: Some(SystemTime::now()),
            places_shown: Some(2),
        };
        let text = status_text(&status);
        assert!(text.contains("listening on 0.0.0.0:1883"));
        assert!(text.contains("HTTP endpoint: listening on 0.0.0.0:8765"));
        assert!(text.contains("3 received, 2 posted, 1 failed"));
        assert!(text.contains("0 min ago"));
        assert!(text.contains("One message per place: 2 in the chat"));
    }

    #[test]
    fn the_status_is_a_plain_notice() {
        // as `RoomMessageEventContent::notice_plain(status_text(..))` before, `m.mentions` added
        let status = Status::default();
        assert_eq!(
            status_message(&status).to_json(None),
            serde_json::json!({"msgtype": "m.notice", "body": status_text(&status), "m.mentions": {}})
        );
    }

    // ── The outbox ──────────────────────────────────────────────────────────

    use mxbot_common::{
        matrix_sdk::{config::RequestConfig, ruma::RoomId},
        send::Retry,
        testing::{
            wiremock::{matchers, Mock, ResponseTemplate},
            MatrixMockServer,
        },
    };

    const ROOM: &str = "!heating:example.org";

    async fn forwarder(client: &Client, dir: &std::path::Path) -> Forwarder {
        let outbox = Outbox::new(
            "heating posts (test)",
            JsonStore::open(dir.join("heating-outbox.json")).unwrap(),
        )
        .with_policy(Policy {
            retry: Retry::default().attempts(1),
            backoff: Duration::ZERO,
            ..Policy::default()
        });
        Forwarder {
            client: client.clone(),
            room_id: RoomId::parse(ROOM).unwrap(),
            heating: HeatingConfig {
                room_id: ROOM.to_owned(),
                show_topic: false,
                replace: Default::default(),
            },
            status: Arc::new(Mutex::new(Status::default())),
            rules: None,
            slots: JsonFile::open(dir.join("heating-messages.json"), IfDamaged::Fail)
                .await
                .unwrap(),
            posts: report("message posts (test)"),
            outbox,
        }
    }

    #[tokio::test]
    async fn a_payload_while_the_homeserver_is_down_is_posted_when_it_is_back_also_after_a_restart()
    {
        let dir = std::env::temp_dir().join(format!("heating-outbox-{}", TransactionId::new()));
        let server = MatrixMockServer::new().await;
        let client = server
            .client_builder()
            .on_builder(|b| b.request_config(RequestConfig::new().disable_retry()))
            .build()
            .await;
        server.mock_room_state_encryption().plain().mount().await;
        server
            .sync_joined_room(&client, &RoomId::parse(ROOM).unwrap())
            .await;
        let down = Mock::given(matchers::method("PUT"))
            .and(matchers::path_regex(r"/send/m\.room\.message/"))
            .respond_with(ResponseTemplate::new(503).set_body_json(
                serde_json::json!({ "errcode": "M_UNKNOWN", "error": "restarting" }),
            ))
            .mount_as_scoped(server.server())
            .await;

        let mut before = forwarder(&client, &dir).await;
        before
            .forward(Incoming {
                source: Source::Http,
                payload: b"Heating off: window open".to_vec(),
            })
            .await;
        assert_eq!(before.status.lock().unwrap().posted, 0);
        assert_eq!(before.outbox.backlog().await.unwrap().0, 1);
        drop(before);
        drop(down);

        // the bot started again, the homeserver is back
        server
            .mock_room_send()
            .ok(mxbot_common::matrix_sdk::ruma::event_id!("$posted"))
            .mock_once()
            .mount()
            .await;
        let mut after = forwarder(&client, &dir).await;
        after.outbox.reconcile().await.unwrap();
        after.deliver().await;
        assert_eq!(after.status.lock().unwrap().posted, 1);
        assert_eq!(after.outbox.backlog().await.unwrap().0, 0);
        let sends: Vec<serde_json::Value> = server
            .server()
            .received_requests()
            .await
            .unwrap()
            .iter()
            .filter(|r| r.url.path().contains("/send/m.room.message/"))
            .map(|r| serde_json::from_slice(&r.body).unwrap())
            .collect();
        assert_eq!(sends.len(), 2, "one failed try, one post");
        assert_eq!(sends[1]["body"], "Heating off: window open");
        let _ = std::fs::remove_dir_all(dir);
    }

    // ── Which message shows which place, across an update ───────────────────

    /// `heating-messages.json` as the image before this one leaves it, every field set: a
    /// place shown by an open-window message, one by an all-clear whose time ran out, and a
    /// replaced message whose deletion did not go through.
    const SLOTS_BEFORE: &str = r#"{
  "places": {
    "2nd floor bathroom": {
      "event_id": "$open2",
      "expires_at": null
    },
    "3rd floor bathroom": {
      "event_id": "$closed3",
      "expires_at": 1000
    }
  },
  "to_delete": [
    "$old1"
  ]
}"#;

    const OPEN_2ND: &str =
        "🥶 In the 2nd floor bathroom a window or door is open. Can someone please close it? 🥶";

    /// A forwarder replacing messages per place, started on the store in `dir`.
    async fn forwarder_on_store(client: &Client, dir: &std::path::Path) -> Forwarder {
        let mut forwarder = forwarder(client, dir).await;
        forwarder.rules = Rules::from_config(&Default::default()).unwrap();
        forwarder
    }

    /// The event IDs the bot asked the server to delete, in order.
    async fn redacted(server: &MatrixMockServer) -> Vec<String> {
        server
            .server()
            .received_requests()
            .await
            .unwrap()
            .iter()
            .filter_map(|r| {
                let path = r.url.path();
                let rest = path.split("/redact/").nth(1)?;
                let id = rest.split('/').next()?;
                Some(id.replace("%24", "$"))
            })
            .collect()
    }

    #[tokio::test]
    async fn the_messages_the_image_before_kept_are_replaced_and_deleted_after_an_update() {
        // the file is what the image before writes
        let mut slots = Slots::default();
        let shown = |id: &str, expires_at| Shown {
            event_id: id.into(),
            expires_at,
        };
        slots.show("2nd floor bathroom".into(), shown("$old1", None));
        slots.show("2nd floor bathroom".into(), shown("$open2", None));
        slots.show("3rd floor bathroom".into(), shown("$closed3", Some(1000)));
        assert_eq!(serde_json::to_string_pretty(&slots).unwrap(), SLOTS_BEFORE);

        let dir = std::env::temp_dir().join(format!("heating-slots-{}", TransactionId::new()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("heating-messages.json"), SLOTS_BEFORE).unwrap();
        let server = MatrixMockServer::new().await;
        let client = server
            .client_builder()
            .on_builder(|b| b.request_config(RequestConfig::new().disable_retry()))
            .build()
            .await;
        server.mock_room_state_encryption().plain().mount().await;
        server
            .sync_joined_room(&client, &RoomId::parse(ROOM).unwrap())
            .await;
        server
            .mock_room_send()
            .ok(mxbot_common::matrix_sdk::ruma::event_id!("$new2"))
            .mock_once()
            .mount()
            .await;
        Mock::given(matchers::method("PUT"))
            .and(matchers::path_regex(r"/redact/"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(serde_json::json!({ "event_id": "$r" })),
            )
            .mount(server.server())
            .await;

        let mut forwarder = forwarder_on_store(&client, &dir).await;
        // the open window again: the message before goes, and the one not deleted yet
        forwarder
            .forward(Incoming {
                source: Source::Http,
                payload: OPEN_2ND.as_bytes().to_vec(),
            })
            .await;
        assert_eq!(forwarder.status.lock().unwrap().posted, 1);
        assert_eq!(redacted(&server).await, ["$old1", "$open2"]);
        // the all-clear's time ran out long ago
        forwarder.expire().await;
        assert_eq!(redacted(&server).await, ["$old1", "$open2", "$closed3"]);
        assert_eq!(forwarder.status.lock().unwrap().places_shown, Some(1));
        drop(forwarder);

        let file: serde_json::Value = serde_json::from_str(
            &std::fs::read_to_string(dir.join("heating-messages.json")).unwrap(),
        )
        .unwrap();
        assert_eq!(
            file,
            serde_json::json!({
                "places": { "2nd floor bathroom": { "event_id": "$new2", "expires_at": null } }
            })
        );

        // a restart: nothing is deleted twice, the new message is the one to replace
        let mut again = forwarder_on_store(&client, &dir).await;
        again.expire().await;
        assert_eq!(redacted(&server).await.len(), 3);
        server
            .mock_room_send()
            .ok(mxbot_common::matrix_sdk::ruma::event_id!("$new3"))
            .mount()
            .await;
        again
            .forward(Incoming {
                source: Source::Http,
                payload: OPEN_2ND.as_bytes().to_vec(),
            })
            .await;
        assert_eq!(
            redacted(&server).await,
            ["$old1", "$open2", "$closed3", "$new2"]
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    // ── What reaches `!heating status` ──────────────────────────────────────

    use mxbot_common::{
        matrix_sdk::ruma::{
            event_id, events::AnySyncTimelineEvent, serde::Raw, user_id,
            MilliSecondsSinceUnixEpoch, UserId,
        },
        testing::{sdk_test, security, Homeserver},
    };

    const HOUSE: &str = "!heating:example.org";
    const ELSEWHERE: &str = "!elsewhere:example.org";
    const ADMIN_DM: &str = "!admin-dm:example.org";
    const ADMIN: &str = "@admin:example.org";

    /// One sync answered with `build`'s rooms (a token of its own each time; mounted for one
    /// request, not scoped: wiremock sorts its mocks by priority, and a scoped mock's guard
    /// would then switch off another one).
    async fn sync_with(
        server: &Homeserver,
        bot: &Bot,
        build: impl FnOnce(&mut sdk_test::SyncResponseBuilder),
    ) {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        let mut builder = sdk_test::SyncResponseBuilder::new();
        build(&mut builder);
        let mut response = builder.build_json_sync_response();
        response["next_batch"] = format!(
            "heating-test-{}",
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        )
        .into();
        Mock::given(matchers::method("GET"))
            .and(matchers::path_regex(r"/sync$"))
            .respond_with(ResponseTemplate::new(200).set_body_json(response))
            .with_priority(1)
            .up_to_n_times(1)
            .mount(server.server().server())
            .await;
        bot.client.sync_once(Default::default()).await.unwrap();
    }

    /// The bot started, in its room, another room and an admin's direct chat, answering
    /// `!heating status` as `main` does.
    async fn heating_bot(
        server: &Homeserver,
        store: &std::path::Path,
    ) -> (Bot, mxbot_common::dispatch::Inbound) {
        let bot = server
            .start_bot(
                store,
                &security(
                    "admin_users = [\"@admin:example.org\"]\n[admin_dm]\nrequire_encryption = false",
                ),
            )
            .await
            .unwrap();
        let (house, elsewhere, dm) = (
            RoomId::parse(HOUSE).unwrap(),
            RoomId::parse(ELSEWHERE).unwrap(),
            RoomId::parse(ADMIN_DM).unwrap(),
        );
        let admin = UserId::parse(ADMIN).unwrap();
        sync_with(server, &bot, |builder| {
            builder
                .add_joined_room(sdk_test::JoinedRoomBuilder::new(&house))
                .add_joined_room(sdk_test::JoinedRoomBuilder::new(&elsewhere));
        })
        .await;
        // the admin's direct chat, and what the server says about it
        server.admin_dm(&bot, &dm, &admin).await;
        for (verb, path) in [
            ("GET", r"/state/m\.room\.encryption"),
            ("PUT", r"/send/m\.room\.message/"),
        ] {
            let answer = if verb == "GET" {
                ResponseTemplate::new(404).set_body_json(
                    serde_json::json!({"errcode": "M_NOT_FOUND", "error": "no encryption"}),
                )
            } else {
                ResponseTemplate::new(200).set_body_json(serde_json::json!({"event_id": "$answer"}))
            };
            Mock::given(matchers::method(verb))
                .and(matchers::path_regex(path))
                .respond_with(answer)
                .mount(server.server().server())
                .await;
        }
        let status: SharedStatus = Arc::new(Mutex::new(Status::default()));
        let inbound = inbound(&bot, house, status).start().await.unwrap();
        (bot, inbound)
    }

    /// `events` in `room`, one sync, handled.
    async fn deliver(
        server: &Homeserver,
        (bot, inbound): &(Bot, mxbot_common::dispatch::Inbound),
        room: &str,
        events: Vec<Raw<AnySyncTimelineEvent>>,
    ) {
        let room = RoomId::parse(room).unwrap();
        sync_with(server, bot, |builder| {
            builder
                .add_joined_room(sdk_test::JoinedRoomBuilder::new(&room).add_timeline_bulk(events));
        })
        .await;
        inbound.settled().await;
    }

    fn from(room: &str, sender: &UserId) -> sdk_test::event_factory::EventFactory {
        sdk_test::event_factory::EventFactory::new()
            .room(RoomId::parse(room).unwrap())
            .sender(sender)
            .server_ts(u64::from(MilliSecondsSinceUnixEpoch::now().0))
    }

    /// The rooms and first lines of what the bot answered.
    async fn answers(server: &Homeserver) -> Vec<(String, String)> {
        server
            .requests_to("/send/m.room.message/")
            .await
            .iter()
            .map(|request| {
                let room = request
                    .url
                    .path()
                    .split('/')
                    .nth(5)
                    .unwrap_or_default()
                    .to_owned();
                let body: serde_json::Value = serde_json::from_slice(&request.body).unwrap();
                let first = body["body"]
                    .as_str()
                    .unwrap_or_default()
                    .lines()
                    .next()
                    .unwrap_or_default()
                    .to_owned();
                (room, first)
            })
            .collect()
    }

    #[tokio::test]
    async fn what_status_is_answered_and_what_not() {
        let server = Homeserver::new().await;
        let store = std::env::temp_dir().join(format!("heating-inbound-{}", TransactionId::new()));
        let bot = heating_bot(&server, &store).await;
        let user = bot.0.user_id.clone();
        let alice = user_id!("@alice:example.org");
        let (house, two_days_ago) = (
            from(HOUSE, alice),
            from(HOUSE, alice)
                .server_ts(u64::from(MilliSecondsSinceUnixEpoch::now().0) - 2 * 24 * 3600 * 1000),
        );
        deliver(
            &server,
            &bot,
            HOUSE,
            vec![
                house.text_msg("!heating status").event_id(event_id!("$asked")).into_raw_sync(),
                from(HOUSE, &user).text_msg("!heating status").event_id(event_id!("$own")).into_raw_sync(),
                two_days_ago.text_msg("!heating status").event_id(event_id!("$old")).into_raw_sync(),
                house
                    .text_msg("* !heating status")
                    .edit(
                        event_id!("$asked"),
                        mxbot_common::matrix_sdk::ruma::events::room::message::RoomMessageEventContentWithoutRelation::text_plain("!heating status"),
                    )
                    .event_id(event_id!("$edit"))
                    .into_raw_sync(),
                house.reaction(event_id!("$asked"), "👍").event_id(event_id!("$tap")).into_raw_sync(),
                house.redaction(event_id!("$tap")).event_id(event_id!("$untap")).into_raw_sync(),
                house.text_msg("!heating status please").event_id(event_id!("$more")).into_raw_sync(),
                house
                    .text_msg("> <@bob:example.org> !heating status\n\n!heating status")
                    .event_id(event_id!("$reply"))
                    .into_raw_sync(),
                house.text_msg("!Heating status").event_id(event_id!("$case")).into_raw_sync(),
                house.notice("!heating status").event_id(event_id!("$notice")).into_raw_sync(),
                house.text_msg("!heating").event_id(event_id!("$bare")).into_raw_sync(),
            ],
        )
        .await;
        deliver(
            &server,
            &bot,
            ELSEWHERE,
            vec![from(ELSEWHERE, alice)
                .text_msg("!heating status")
                .event_id(event_id!("$else"))
                .into_raw_sync()],
        )
        .await;
        let admin = UserId::parse(ADMIN).unwrap();
        deliver(
            &server,
            &bot,
            ADMIN_DM,
            vec![
                from(ADMIN_DM, &admin)
                    .text_msg("!heating status")
                    .event_id(event_id!("$dm"))
                    .into_raw_sync(),
                from(ADMIN_DM, &admin)
                    .text_msg("!admin status")
                    .event_id(event_id!("$console"))
                    .into_raw_sync(),
                from(ADMIN_DM, alice)
                    .text_msg("!heating status")
                    .event_id(event_id!("$intruder"))
                    .into_raw_sync(),
            ],
        )
        .await;
        assert_eq!(
            answers(&server).await,
            [
                (HOUSE.to_owned(), "🔥 heating-bot".to_owned()),
                (HOUSE.to_owned(), "🔥 heating-bot".to_owned()),
                (ADMIN_DM.to_owned(), "🔥 heating-bot".to_owned()),
                (ADMIN_DM.to_owned(), "🤖 test-bot 0.0.0".to_owned()),
            ]
        );
        let _ = std::fs::remove_dir_all(store);
    }

    #[tokio::test]
    async fn a_status_question_the_server_sends_twice_is_answered_once() {
        let server = Homeserver::new().await;
        let store = std::env::temp_dir().join(format!("heating-inbound-{}", TransactionId::new()));
        let bot = heating_bot(&server, &store).await;
        let asked = || {
            from(HOUSE, user_id!("@alice:example.org"))
                .text_msg("!heating status")
                .event_id(event_id!("$asked"))
                .into_raw_sync()
        };
        deliver(&server, &bot, HOUSE, vec![asked()]).await;
        deliver(&server, &bot, HOUSE, vec![asked()]).await;
        assert_eq!(answers(&server).await.len(), 1);
        let _ = std::fs::remove_dir_all(store);
    }

    #[tokio::test]
    async fn status_after_more_than_one_space_or_a_tab_is_answered_too() {
        let server = Homeserver::new().await;
        let store = std::env::temp_dir().join(format!("heating-inbound-{}", TransactionId::new()));
        let bot = heating_bot(&server, &store).await;
        let alice = from(HOUSE, user_id!("@alice:example.org"));
        deliver(
            &server,
            &bot,
            HOUSE,
            vec![
                alice
                    .text_msg("!heating  status")
                    .event_id(event_id!("$spaces"))
                    .into_raw_sync(),
                alice
                    .text_msg("!heating\tstatus")
                    .event_id(event_id!("$tab"))
                    .into_raw_sync(),
            ],
        )
        .await;
        assert_eq!(answers(&server).await.len(), 2);
        let _ = std::fs::remove_dir_all(store);
    }
}
