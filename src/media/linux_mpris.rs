//! Linux MPRIS2 D-Bus media session controller (pure Rust via `zbus`).

use crate::media::{friendly_app_name, is_blacklisted_app, PlayerBackend, PlayerSession};
use zbus::fdo::DBusProxy;
use zbus::{Connection, Proxy};

const MPRIS_PREFIX: &str = "org.mpris.MediaPlayer2.";
const MPRIS_PATH: &str = "/org/mpris/MediaPlayer2";
const PLAYER_IFACE: &str = "org.mpris.MediaPlayer2.Player";

pub async fn list_sessions() -> Result<Vec<PlayerSession>, String> {
    let conn = Connection::session()
        .await
        .map_err(|e| format!("D-Bus session error: {e}"))?;
    let dbus = DBusProxy::new(&conn)
        .await
        .map_err(|e| format!("DBusProxy error: {e}"))?;
    let names = dbus
        .list_names()
        .await
        .map_err(|e| format!("list_names error: {e}"))?;

    let mut out = Vec::new();
    for bus_name in names {
        let name = bus_name.as_str();
        if !name.starts_with(MPRIS_PREFIX) || is_blacklisted_app(name) {
            continue;
        }
        let is_playing = query_playback_status(&conn, name)
            .await
            .is_some_and(|status| status.eq_ignore_ascii_case("Playing"));

        out.push(PlayerSession {
            id: name.to_string(),
            display_name: friendly_app_name(name),
            is_playing,
            backend: PlayerBackend::LinuxMpris,
        });
    }
    Ok(out)
}

async fn query_playback_status(conn: &Connection, bus_name: &str) -> Option<String> {
    let proxy = Proxy::new(conn, bus_name, MPRIS_PATH, PLAYER_IFACE)
        .await
        .ok()?;
    proxy.get_property::<String>("PlaybackStatus").await.ok()
}

pub async fn pause(bus_name: &str) -> bool {
    call_method(bus_name, "Pause").await
}

pub async fn play(bus_name: &str) -> bool {
    call_method(bus_name, "Play").await
}

async fn call_method(bus_name: &str, method: &str) -> bool {
    let Ok(conn) = Connection::session().await else {
        return false;
    };
    let Ok(proxy) = Proxy::new(&conn, bus_name, MPRIS_PATH, PLAYER_IFACE).await else {
        return false;
    };
    proxy.call_method(method, &()).await.is_ok()
}
