//! Twitch integration: Public Client PKCE OAuth, Helix REST API, EventSub WebSocket,
//! and chat command parsing + whitelist authorization for free audio & clip song requests.

pub mod api;
pub mod auth;
pub mod eventsub;

/// Built-in QA/developer testing login always permitted to invoke song-request commands.
const BUILTIN_TESTER_LOGIN: &str = "vokkiry";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChatCommand {
    /// `<sr_command> <query>` (`with_clip: false`) or `<sr_clip_command> <query>` (`with_clip: true`)
    SongRequest { query: String, with_clip: bool },
    /// `!skip` (broadcaster / moderator)
    Skip,
    /// `!queue`
    Queue,
    /// `!song` / `!np`
    NowPlaying,
}

/// Normalize a Twitch chat command with a fallback default (trim, first token, leading `!`, lowercase).
pub fn normalize_command_with_default(raw: &str, default_cmd: &str) -> String {
    let token = raw
        .split_whitespace()
        .next()
        .unwrap_or("")
        .trim()
        .to_lowercase();
    let stripped = token.trim_start_matches('!');
    if stripped.is_empty() {
        default_cmd.to_string()
    } else {
        format!("!{stripped}")
    }
}

/// Normalize the audio song-request command (defaults to `"!sr"`).
pub fn normalize_command(raw: &str) -> String {
    normalize_command_with_default(raw, "!sr")
}

/// Normalize the video-clip song-request command (defaults to `"!src"`).
pub fn normalize_clip_command(raw: &str) -> String {
    normalize_command_with_default(raw, "!src")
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

/// Returns `true` if `user_login` matches any entry in `whitelist` (case-insensitive, `@`-tolerant).
pub fn is_in_whitelist(user_login: &str, whitelist: &[String]) -> bool {
    let login = normalize_login(user_login);
    !login.is_empty() && whitelist.iter().any(|entry| normalize_login(entry) == login)
}

/// Returns `true` if `user_login` is banned on the channel (never bans the built-in tester login).
pub fn is_user_banned(user_login: &str, banned_users: &[String]) -> bool {
    let login = normalize_login(user_login);
    if login.is_empty() || login == BUILTIN_TESTER_LOGIN {
        return false;
    }
    banned_users
        .iter()
        .any(|entry| normalize_login(entry) == login)
}

/// Check whether `user_login` is allowed to use free song-request chat commands.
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

/// Parse viewer/moderator chat commands using configured `sr_command` (audio) and `sr_clip_command` (clip).
pub fn parse_chat_command(
    text: &str,
    sr_command: &str,
    sr_clip_command: &str,
) -> Option<ChatCommand> {
    let trimmed = text.trim();
    if !trimmed.starts_with('!') {
        return None;
    }
    let mut parts = trimmed.splitn(2, char::is_whitespace);
    let cmd = parts.next()?.to_lowercase();
    let arg = parts.next().unwrap_or("").trim();

    let active_sr = normalize_command(sr_command);
    let active_clip = normalize_clip_command(sr_clip_command);

    // Check clip command first (unless both are accidentally identical, in which case audio wins)
    let is_clip_cmd = active_clip != active_sr
        && (cmd == active_clip || (active_clip == "!src" && cmd == "!srclip"));
    if is_clip_cmd {
        return (!arg.is_empty()).then(|| ChatCommand::SongRequest {
            query: arg.to_string(),
            with_clip: true,
        });
    }

    let is_sr_cmd = cmd == active_sr
        || (active_sr == "!sr" && matches!(cmd.as_str(), "!request" | "!songrequest" | "!заказ"));
    if is_sr_cmd {
        return (!arg.is_empty()).then(|| ChatCommand::SongRequest {
            query: arg.to_string(),
            with_clip: false,
        });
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
            parse_chat_command("!sr https://youtu.be/dQw4w9WgXcQ", "!sr", "!src"),
            Some(ChatCommand::SongRequest {
                query: "https://youtu.be/dQw4w9WgXcQ".into(),
                with_clip: false,
            })
        );
        assert_eq!(
            parse_chat_command("!src https://youtu.be/dQw4w9WgXcQ", "!sr", "!src"),
            Some(ChatCommand::SongRequest {
                query: "https://youtu.be/dQw4w9WgXcQ".into(),
                with_clip: true,
            })
        );
        assert_eq!(
            parse_chat_command("!srclip Кино - Группа крови", "!sr", "!src"),
            Some(ChatCommand::SongRequest {
                query: "Кино - Группа крови".into(),
                with_clip: true,
            })
        );
        assert_eq!(
            parse_chat_command("!заказ Кино - Группа крови", "!sr", "!src"),
            Some(ChatCommand::SongRequest {
                query: "Кино - Группа крови".into(),
                with_clip: false,
            })
        );
        assert_eq!(parse_chat_command("!sr", "!sr", "!src"), None);
        assert_eq!(parse_chat_command("!src", "!sr", "!src"), None);
        assert_eq!(
            parse_chat_command("!skip", "!sr", "!src"),
            Some(ChatCommand::Skip)
        );
        assert_eq!(
            parse_chat_command("!скип", "!sr", "!src"),
            Some(ChatCommand::Skip)
        );
        assert_eq!(
            parse_chat_command("!queue", "!sr", "!src"),
            Some(ChatCommand::Queue)
        );
        assert_eq!(
            parse_chat_command("!song", "!sr", "!src"),
            Some(ChatCommand::NowPlaying)
        );
        assert_eq!(parse_chat_command("обычное сообщение", "!sr", "!src"), None);
    }

    #[test]
    fn parses_custom_sr_and_clip_commands() {
        assert_eq!(normalize_command("  free  "), "!free");
        assert_eq!(normalize_command("!Музыка"), "!музыка");
        assert_eq!(normalize_command("   "), "!sr");
        assert_eq!(normalize_clip_command("  клип "), "!клип");
        assert_eq!(normalize_clip_command(""), "!src");

        assert_eq!(
            parse_chat_command("!vip https://youtu.be/dQw4w9WgXcQ", "vip", "clip"),
            Some(ChatCommand::SongRequest {
                query: "https://youtu.be/dQw4w9WgXcQ".into(),
                with_clip: false,
            })
        );
        assert_eq!(
            parse_chat_command("!clip https://youtu.be/dQw4w9WgXcQ", "vip", "clip"),
            Some(ChatCommand::SongRequest {
                query: "https://youtu.be/dQw4w9WgXcQ".into(),
                with_clip: true,
            })
        );
        assert_eq!(parse_chat_command("!sr something", "!vip", "!clip"), None);
        assert_eq!(
            parse_chat_command("!трек Daft Punk", "!трек", "!клип"),
            Some(ChatCommand::SongRequest {
                query: "Daft Punk".into(),
                with_clip: false,
            })
        );
    }

    #[test]
    fn whitelist_authorization_allows_whitelisted_broadcaster_and_tester() {
        let wl = vec!["Alice_RU".to_string(), "@bob".to_string()];

        assert!(can_use_free_sr("alice_ru", "streamer", true, &wl));
        assert!(can_use_free_sr("BOB", "streamer", true, &wl));
        assert!(can_use_free_sr("streamer", "streamer", true, &wl));
        assert!(!can_use_free_sr("random_viewer", "streamer", true, &wl));

        assert!(can_use_free_sr("vokkiry", "streamer", true, &[]));
        assert!(can_use_free_sr("Vokkiry", "streamer", true, &wl));

        assert!(can_use_free_sr("random_viewer", "streamer", false, &[]));
    }

    #[test]
    fn user_ban_check_normalizes_and_protects_tester() {
        let bans = vec!["@Troll_User".to_string(), "vokkiry".to_string()];
        assert!(is_user_banned("troll_user", &bans));
        assert!(is_user_banned("  TROLL_USER ", &bans));
        assert!(!is_user_banned("good_viewer", &bans));
        assert!(!is_user_banned("vokkiry", &bans));
        assert!(!is_user_banned("", &bans));
        assert!(is_in_whitelist("@Alice", &["alice".to_string()]));
        assert!(!is_in_whitelist("bob", &["alice".to_string()]));
    }
}
