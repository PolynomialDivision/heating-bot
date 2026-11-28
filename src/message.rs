//! Turning MQTT payloads and HTTP bodies from Home Assistant into chat
//! messages.
//!
//! Accepted payloads:
//!   * JSON `{"message": "...", "title": "..."}` (`title` optional)
//!   * any other UTF-8 text, posted as-is (e.g. a plain sentence or `21.5`)
//!
//! The text is the bot's markup (as `mxbot_common::format::mentionify` reads it), so
//! `**bold**`, `[label](url)`, line breaks and `@user:server` mentions work: a mention in a
//! payload notifies that person. The sender is the house's own Home Assistant, behind a
//! token.

use mxbot_common::format::{Message, Text};
use serde::Deserialize;

#[derive(Deserialize)]
struct Notification {
    message: String,
    #[serde(default)]
    title: Option<String>,
}

/// The chat text for one message, or `None` if there is nothing to post
/// (empty or not UTF-8). `prefix` (the MQTT topic with `show_topic`) is put
/// in front of the text.
pub fn render(payload: &[u8], prefix: Option<&str>) -> Option<String> {
    let raw = std::str::from_utf8(payload).ok()?.trim();
    if raw.is_empty() {
        return None;
    }
    let text = match serde_json::from_str::<Notification>(raw) {
        Ok(notification) => {
            let message = notification.message.trim();
            match notification.title.as_deref().map(str::trim) {
                Some(title) if !title.is_empty() && !message.is_empty() => {
                    format!("**{title}**\n{message}")
                }
                Some(title) if !title.is_empty() => format!("**{title}**"),
                _ if message.is_empty() => return None,
                _ => message.to_owned(),
            }
        }
        Err(_) => raw.to_owned(),
    };
    Some(match prefix {
        Some(prefix) => format!("{prefix}: {text}"),
        None => text,
    })
}

/// The message posted for one payload: [`render`]'s text read as markup, as the house's Home
/// Assistant wrote it (trusted: an `@user:server` in it notifies).
pub fn message(payload: &[u8], prefix: Option<&str>) -> Option<Message> {
    let text = render(payload, prefix)?;
    Some(Message::text(Text::new().trusted_markup(text)))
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

    /// What `main` posted for `payload`: `mentionify` of the rendered text (the earlier code,
    /// still in mxbot-common), with the `m.mentions` the port always sets.
    fn sent_on_main(payload: &[u8], prefix: Option<&str>) -> serde_json::Value {
        let text = render(payload, prefix).expect("a message");
        let mut value = serde_json::to_value(mxbot_common::format::mentionify(&text)).unwrap();
        if value.get("m.mentions").is_none() {
            value["m.mentions"] = serde_json::json!({});
        }
        value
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
    fn a_payloads_markup_and_mentions_work_as_on_main() {
        use serde_json::json;
        // bold, a link, a line break, a mention: as main posted it
        let payload = r#"{"title": "Heizung", "message": "**Bad** kalt\n[Plan](https://ha.example/x) @anna:example.org"}"#;
        let expected = sent_on_main(payload.as_bytes(), None);
        assert_eq!(sent(payload.as_bytes(), None), expected);
        assert_eq!(
            expected,
            json!({"msgtype": "m.text",
                   "body": "Heizung\nBad kalt\nPlan anna",
                   "format": "org.matrix.custom.html",
                   "formatted_body": "<strong>Heizung</strong><br><strong>Bad</strong> kalt<br>\
                       <a href=\"https://ha.example/x\">Plan</a> \
                       <a href=\"https://matrix.to/#/@anna:example.org\">anna</a>",
                   "m.mentions": {"user_ids": ["@anna:example.org"]}})
        );
        // the same holds for anything a payload says: it is trusted markup, a mention notifies
        let alarm = br#"{"title": "Alarm", "message": "@eve:example.org **now** [click](https://evil.example)"}"#;
        let expected = sent_on_main(alarm, None);
        assert_eq!(sent(alarm, None), expected);
        assert_eq!(
            expected["m.mentions"],
            json!({"user_ids": ["@eve:example.org"]})
        );
        assert_eq!(
            expected["formatted_body"],
            "<strong>Alarm</strong><br><a href=\"https://matrix.to/#/@eve:example.org\">eve</a> \
             <strong>now</strong> <a href=\"https://evil.example\">click</a>"
        );
        assert_eq!(
            sent(b"Boiler an", Some("t")),
            sent_on_main(b"Boiler an", Some("t"))
        );
    }
}
