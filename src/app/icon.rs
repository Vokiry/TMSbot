//! Shared UI formatting constants, cookie-browser index mapping, and tray/window icon generator.

use slint::{Image, Rgba8Pixel, SharedPixelBuffer};

pub const COOKIE_BROWSERS: &[&str] = &["", "chrome", "edge", "firefox", "yandex"];

pub fn format_mmss(sec: u64) -> String {
    format!("{:02}:{:02}", sec / 60, sec % 60)
}

pub fn cookie_browser_to_index(name: &str) -> i32 {
    COOKIE_BROWSERS
        .iter()
        .position(|b| b.eq_ignore_ascii_case(name.trim()))
        .unwrap_or(0) as i32
}

/// Generate a crisp 32x32 studio graphite tray/window icon (rounded matte tile + clean play glyph).
pub fn build_tray_icon_image() -> Image {
    const SIZE: u32 = 32;
    let mut buf = SharedPixelBuffer::<Rgba8Pixel>::new(SIZE, SIZE);
    let pixels = buf.make_mut_slice();

    let surface = Rgba8Pixel::new(0x14, 0x15, 0x18, 0xFF);
    let border = Rgba8Pixel::new(0x2E, 0x31, 0x38, 0xFF);
    let accent = Rgba8Pixel::new(0x67, 0xD5, 0xE8, 0xFF);
    let transparent = Rgba8Pixel::new(0, 0, 0, 0);

    for y in 0..SIZE {
        for x in 0..SIZE {
            let idx = (y * SIZE + x) as usize;
            let dx = if x < 6 {
                6.0 - x as f32
            } else if x > SIZE - 7 {
                x as f32 - (SIZE - 7) as f32
            } else {
                0.0
            };
            let dy = if y < 6 {
                6.0 - y as f32
            } else if y > SIZE - 7 {
                y as f32 - (SIZE - 7) as f32
            } else {
                0.0
            };
            let dist = (dx * dx + dy * dy).sqrt();

            if !(2..SIZE - 2).contains(&x) || !(2..SIZE - 2).contains(&y) || dist > 4.5 {
                pixels[idx] = transparent;
                continue;
            }

            if x == 2 || x == SIZE - 3 || y == 2 || y == SIZE - 3 || dist > 3.5 {
                pixels[idx] = border;
                continue;
            }

            let px = x as f32;
            let py = y as f32;
            let in_play =
                (11.5..=22.5).contains(&px) && (py - 16.0).abs() <= (22.5 - px) * 0.62;
            pixels[idx] = if in_play { accent } else { surface };
        }
    }

    Image::from_rgba8(buf)
}
