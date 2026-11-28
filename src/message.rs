//! Turning MQTT payloads and HTTP bodies from Home Assistant into chat
//! messages.
//!
//! Accepted payloads:
//!   * JSON `{"message": "...", "title": "..."}` (`title` optional)
//!   * any other UTF-8 text, posted as-is (e.g. a plain sentence or `21.5`)
//!
//! The payload is shown as it is: markup or an `@user:server` in it is text and notifies
//! nobody (the payload comes from outside the bot). Only the title is bold.

use mxbot_common::format::{Message, Text};
use serde::Deserialize;

#[derive(Deserialize)]
struct Notification {
    message: String,
    #[serde(default)]
    title: Option<String>,
}

/// A payload's title (bold) and text.
struct Parts<'a> {
    title: Option<&'a str>,
    text: &'a str,
}

fn parse<'a>(raw: &'a str, notification: Option<&'a Notification>) -> Option<Parts<'a>> {
    match notification {
        Some(notification) => {
            let message = notification.message.trim();
            match notification.title.as_deref().map(str::trim) {
                Some(title) if !title.is_empty() => Some(Parts {
                    title: Some(title),
                    text: message,
                }),
                _ if message.is_empty() => None,
                _ => Some(Parts {
                    title: None,
                    text: message,
                }),
            }
        }
        None => Some(Parts {
            title: None,
            text: raw,
        }),
    }
}

/// The trimmed UTF-8 payload and its notification, if it is one.
fn read(payload: &[u8]) -> Option<(&str, Option<Notification>)> {
    let raw = std::str::from_utf8(payload).ok()?.trim();
    if raw.is_empty() {
        return None;
    }
    Some((raw, serde_json::from_str::<Notification>(raw).ok()))
}

/// The chat text for one message, or `None` if there is nothing to post
/// (empty or not UTF-8). `prefix` (the MQTT topic with `show_topic`) is put
/// in front of the text. (What the replace rules match against.)
pub fn render(payload: &[u8], prefix: Option<&str>) -> Option<String> {
    let (raw, notification) = read(payload)?;
    let parts = parse(raw, notification.as_ref())?;
    let text = match (parts.title, parts.text) {
        (Some(title), "") => format!("**{title}**"),
        (Some(title), text) => format!("**{title}**\n{text}"),
        (None, text) => text.to_owned(),
    };
    Some(match prefix {
        Some(prefix) => format!("{prefix}: {text}"),
        None => text,
    })
}

/// The message posted for one payload ([`render`]'s text): the title bold, everything else
/// as it is.
pub fn message(payload: &[u8], prefix: Option<&str>) -> Option<Message> {
    let (raw, notification) = read(payload)?;
    let parts = parse(raw, notification.as_ref())?;
    let mut text = Text::new();
    if let Some(prefix) = prefix {
        text = text.push(format!("{prefix}: "));
    }
    match (parts.title, parts.text) {
        (Some(title), "") => text = text.bold(title),
        (Some(title), body) => text = text.bold(title).line().push(body),
        (None, body) => text = text.push(body),
    }
    Some(Message::text(text))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_notifications_use_title_and_message() {
        assert_eq!(
            render(
                r#"{"title": "Heizung", "message": "Wohnzimmer unter 18 °C"}"#.as_bytes(),
                None
            )
            .as_deref(),
            Some("**Heizung**\nWohnzimmer unter 18 °C")
        );
        assert_eq!(
            render(br#"{"message": " Nur Text "}"#, None).as_deref(),
            Some("Nur Text")
        );
    }

    #[test]
    fn plain_payloads_are_posted_verbatim() {
        assert_eq!(render(b"Boiler an\n", None).as_deref(), Some("Boiler an"));
        assert_eq!(render(b"21.5", None).as_deref(), Some("21.5"));
        // JSON that isn't a notification is still just text.
        assert_eq!(
            render(br#"{"temp": 21.5}"#, None).as_deref(),
            Some(r#"{"temp": 21.5}"#)
        );
    }

    #[test]
    fn empty_and_binary_payloads_are_skipped() {
        assert_eq!(render(b"   ", None), None);
        assert_eq!(render(br#"{"message": ""}"#, None), None);
        assert_eq!(render(&[0xff, 0xfe], None), None);
    }

    #[test]
    fn topic_prefix_is_optional() {
        assert_eq!(
            render(b"an", Some("heating/boiler")).as_deref(),
            Some("heating/boiler: an")
        );
    }

    /// What the bot posts for `payload` (the content of the send).
    fn sent(payload: &[u8], prefix: Option<&str>) -> serde_json::Value {
        message(payload, prefix).expect("a message").to_json(None)
    }

    #[test]
    fn what_is_posted_for_a_payload() {
        use serde_json::json;
        assert_eq!(
            sent(
                r#"{"title": "Heizung", "message": "Wohnzimmer < 18 °C"}"#.as_bytes(),
                None
            ),
            json!({"msgtype": "m.text", "body": "Heizung\nWohnzimmer < 18 °C",
                   "format": "org.matrix.custom.html",
                   "formatted_body": "<strong>Heizung</strong><br>Wohnzimmer &lt; 18 °C",
                   "m.mentions": {}})
        );
        assert_eq!(
            sent(b"Boiler an", None),
            json!({"msgtype": "m.text", "body": "Boiler an", "m.mentions": {}})
        );
        assert_eq!(
            sent(
                br#"{"title": "Fenster", "message": "offen"}"#,
                Some("heating/window")
            ),
            json!({"msgtype": "m.text", "body": "heating/window: Fenster\noffen",
                   "format": "org.matrix.custom.html",
                   "formatted_body": "heating/window: <strong>Fenster</strong><br>offen",
                   "m.mentions": {}})
        );
    }

    #[test]
    fn a_payload_is_shown_as_it_is_and_mentions_nobody() {
        use serde_json::json;
        let payload = r#"{"title": "**Alarm** @eve:example.org",
                          "message": "@eve:example.org [click](https://evil.example) **now**"}"#;
        let alarm = sent(payload.as_bytes(), None);
        assert_eq!(
            alarm["body"],
            "**Alarm** @eve:example.org\n@eve:example.org [click](https://evil.example) **now**"
        );
        assert_eq!(
            alarm["formatted_body"],
            "<strong>**Alarm** @eve:example.org</strong><br>\
             @eve:example.org [click](https://evil.example) **now**"
        );
        assert_eq!(alarm["m.mentions"], json!({}));
        let plain = sent(b"@eve:example.org **x** [y](https://e.example)", None);
        assert_eq!(
            plain["body"],
            "@eve:example.org **x** [y](https://e.example)"
        );
        assert!(plain.get("formatted_body").is_none());
        assert_eq!(plain["m.mentions"], json!({}));
    }

    #[test]
    fn the_rules_see_the_same_text_as_before() {
        // the replace rules match `render`'s text, the bold title marked as before
        assert_eq!(
            render(br#"{"title": "Fenster", "message": "offen"}"#, Some("t")).as_deref(),
            Some("t: **Fenster**\noffen")
        );
        assert_eq!(
            render(br#"{"title": " T ", "message": ""}"#, None).as_deref(),
            Some("**T**")
        );
        assert!(message(br#"{"title": "T", "message": ""}"#, None).is_some());
        assert!(message(b"   ", None).is_none());
    }
}
