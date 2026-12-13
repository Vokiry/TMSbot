//! Twitch integration: Public Client Device Code Flow, Helix REST API, and EventSub WebSocket.

pub mod api;
pub mod auth;
pub mod eventsub;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChatCommand {
    /// `!sr <query or url>`
    SongRequest(String),
    /// `!skip` (broadcaster / moderator)
    Skip,
    /// `!queue`
    Queue,
    /// `!song` / `!np`
    NowPlaying,
}

/// Parse viewer/moderator chat commands from a Twitch chat message.
pub fn parse_chat_command(text: &str) -> Option<ChatCommand> {
    let trimmed = text.trim();
    if !trimmed.starts_with('!') {
        return None;
    }
    let mut parts = trimmed.splitn(2, char::is_whitespace);
    let cmd = parts.next()?.to_ascii_lowercase();
    let arg = parts.next().unwrap_or("").trim();

    match cmd.as_str() {
        "!sr" | "!request" | "!songrequest" | "!заказ" if !arg.is_empty() => {
            Some(ChatCommand::SongRequest(arg.to_string()))
        }
        "!skip" | "!скип" => Some(ChatCommand::Skip),
        "!queue" | "!очередь" => Some(ChatCommand::Queue),
        "!song" | "!np" | "!трек" => Some(ChatCommand::NowPlaying),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_ru_and_en_chat_commands() {
        assert_eq!(
            parse_chat_command("!sr https://youtu.be/dQw4w9WgXcQ"),
            Some(ChatCommand::SongRequest("https://youtu.be/dQw4w9WgXcQ".into()))
        );
        assert_eq!(
            parse_chat_command("!заказ Кино - Группа крови"),
            Some(ChatCommand::SongRequest("Кино - Группа крови".into()))
        );
        assert_eq!(parse_chat_command("!sr"), None);
        assert_eq!(parse_chat_command("!skip"), Some(ChatCommand::Skip));
        assert_eq!(parse_chat_command("!скип"), Some(ChatCommand::Skip));
        assert_eq!(parse_chat_command("!queue"), Some(ChatCommand::Queue));
        assert_eq!(parse_chat_command("!song"), Some(ChatCommand::NowPlaying));
        assert_eq!(parse_chat_command("обычное сообщение"), None);
    }
}
