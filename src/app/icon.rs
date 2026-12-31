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

/// Generate a crisp 32x32 Swiss Obsidian (0px Glacial Harmony) tray/window icon:
/// Crust `#11111b` square tile, 16% `#cdd6f4` seam border, 1px Sky→Mauve top beam, Sky play glyph.
pub fn build_tray_icon_image() -> Image {
    const SIZE: u32 = 32;
    let mut buf = SharedPixelBuffer::<Rgba8Pixel>::new(SIZE, SIZE);
    let pixels = buf.make_mut_slice();

    let surface = Rgba8Pixel::new(0x11, 0x11, 0x1B, 0xFF);
    let border = Rgba8Pixel::new(0x37, 0x39, 0x4A, 0xFF);
    let sky = Rgba8Pixel::new(0x89, 0xDC, 0xEB, 0xFF);
    let mauve = Rgba8Pixel::new(0xCB, 0xA6, 0xF7, 0xFF);
    let transparent = Rgba8Pixel::new(0, 0, 0, 0);

    for y in 0..SIZE {
        for x in 0..SIZE {
            let idx = (y * SIZE + x) as usize;
            if !(2..SIZE - 2).contains(&x) || !(2..SIZE - 2).contains(&y) {
                pixels[idx] = transparent;
                continue;
            }

            if x == 2 || x == SIZE - 3 || y == 2 || y == SIZE - 3 {
                pixels[idx] = border;
                continue;
            }

            if y == 3 {
                pixels[idx] = if x < 20 { sky } else { mauve };
                continue;
            }

            let px = x as f32;
            let py = y as f32;
            let in_play =
                (11.5..=22.5).contains(&px) && (py - 16.5).abs() <= (22.5 - px) * 0.62;
            pixels[idx] = if in_play { sky } else { surface };
        }
    }

    Image::from_rgba8(buf)
}
