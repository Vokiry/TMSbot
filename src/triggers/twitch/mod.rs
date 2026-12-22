//! Twitch integration: Public Client PKCE OAuth, Helix REST API, EventSub WebSocket,
//! and chat command parsing + whitelist authorization for free song requests.

pub mod api;
pub mod auth;
pub mod eventsub;

/// Built-in QA/developer testing login always permitted to invoke the song-request command.
const BUILTIN_TESTER_LOGIN: &str = "vokkiry";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChatCommand {
    /// `<sr_command> <query or url>` (default `!sr`)
    SongRequest(String),
    /// `!skip` (broadcaster / moderator)
    Skip,
    /// `!queue`
    Queue,
    /// `!song` / `!np`
    NowPlaying,
}

/// Normalize a Twitch chat command (trim, first token, ensure leading `!`, lowercase).
/// Falls back to `"!sr"` if empty.
pub fn normalize_command(raw: &str) -> String {
    let token = raw
        .split_whitespace()
        .next()
        .unwrap_or("")
        .trim()
        .to_lowercase();
    let stripped = token.trim_start_matches('!');
    if stripped.is_empty() {
        "!sr".to_string()
    } else {
        format!("!{stripped}")
    }
}

/// Normalize a Twitch username/login (trim whitespace, strip leading `@`, lowercase).
pub fn normalize_login(raw: &str) -> String {
    raw.trim()
        .trim_start_matches('@')
        .trim()
        .to_ascii_lowercase()
}

/// Returns `true` if `user_login` is the built-in tester login.
pub fn is_builtin_tester(user_login: &str) -> bool {
    normalize_login(user_login) == BUILTIN_TESTER_LOGIN
}

/// Check whether `user_login` is allowed to use the free song-request chat command.
///
/// - When `whitelist_only` is `false`, any chatter is allowed.
/// - When `whitelist_only` is `true`, allows:
///   - the channel broadcaster,
///   - any login in `whitelist`,
///   - the built-in tester login (always allowed without appearing in the whitelist).
pub fn can_use_free_sr(
    user_login: &str,
    broadcaster_login: &str,
    whitelist_only: bool,
    whitelist: &[String],
) -> bool {
    if !whitelist_only {
        return true;
    }
    let login = normalize_login(user_login);
    if login.is_empty() {
        return false;
    }
    if login == BUILTIN_TESTER_LOGIN {
        return true;
    }
    if !broadcaster_login.trim().is_empty() && login == normalize_login(broadcaster_login) {
        return true;
    }
    whitelist.iter().any(|entry| normalize_login(entry) == login)
}

/// Parse viewer/moderator chat commands from a Twitch chat message using the configured
/// `sr_command` (e.g. `"!sr"`, `"!vip"`, `"!музыка"`).
pub fn parse_chat_command(text: &str, sr_command: &str) -> Option<ChatCommand> {
    let trimmed = text.trim();
    if !trimmed.starts_with('!') {
        return None;
    }
    let mut parts = trimmed.splitn(2, char::is_whitespace);
    let cmd = parts.next()?.to_lowercase();
    let arg = parts.next().unwrap_or("").trim();

    let active_sr = normalize_command(sr_command);
    let is_sr_cmd = cmd == active_sr
        || (active_sr == "!sr" && matches!(cmd.as_str(), "!request" | "!songrequest" | "!заказ"));

    if is_sr_cmd {
        return (!arg.is_empty()).then(|| ChatCommand::SongRequest(arg.to_string()));
    }

    match cmd.as_str() {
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
            parse_chat_command("!sr https://youtu.be/dQw4w9WgXcQ", "!sr"),
            Some(ChatCommand::SongRequest(
                "https://youtu.be/dQw4w9WgXcQ".into()
            ))
        );
        assert_eq!(
            parse_chat_command("!заказ Кино - Группа крови", "!sr"),
            Some(ChatCommand::SongRequest("Кино - Группа крови".into()))
        );
        assert_eq!(parse_chat_command("!sr", "!sr"), None);
        assert_eq!(parse_chat_command("!skip", "!sr"), Some(ChatCommand::Skip));
        assert_eq!(parse_chat_command("!скип", "!sr"), Some(ChatCommand::Skip));
        assert_eq!(
            parse_chat_command("!queue", "!sr"),
            Some(ChatCommand::Queue)
        );
        assert_eq!(
            parse_chat_command("!song", "!sr"),
            Some(ChatCommand::NowPlaying)
        );
        assert_eq!(parse_chat_command("обычное сообщение", "!sr"), None);
    }

    #[test]
    fn parses_custom_sr_command_and_normalizes() {
        assert_eq!(normalize_command("  free  "), "!free");
        assert_eq!(normalize_command("!Музыка"), "!музыка");
        assert_eq!(normalize_command("   "), "!sr");
        assert_eq!(normalize_command("!!!"), "!sr");

        assert_eq!(
            parse_chat_command("!vip https://youtu.be/dQw4w9WgXcQ", "vip"),
            Some(ChatCommand::SongRequest(
                "https://youtu.be/dQw4w9WgXcQ".into()
            ))
        );
        // Old default !sr does not trigger when streamer picked a custom command
        assert_eq!(parse_chat_command("!sr something", "!vip"), None);
        // Custom command wins even if it collides with !трек
        assert_eq!(
            parse_chat_command("!трек Daft Punk", "!трек"),
            Some(ChatCommand::SongRequest("Daft Punk".into()))
        );
    }

    #[test]
    fn whitelist_authorization_allows_whitelisted_broadcaster_and_tester() {
        let wl = vec!["Alice_RU".to_string(), "@bob".to_string()];

        // Whitelist mode ON
        assert!(can_use_free_sr("alice_ru", "streamer", true, &wl));
        assert!(can_use_free_sr("BOB", "streamer", true, &wl));
        assert!(can_use_free_sr("streamer", "streamer", true, &wl));
        assert!(!can_use_free_sr("random_viewer", "streamer", true, &wl));

        // Built-in tester always allowed even with empty whitelist
        assert!(can_use_free_sr("vokkiry", "streamer", true, &[]));
        assert!(can_use_free_sr("Vokkiry", "streamer", true, &wl));

        // Whitelist mode OFF: anyone allowed
        assert!(can_use_free_sr("random_viewer", "streamer", false, &[]));
    }
}
