use tauri::image::Image;

/// Five monochrome menu-bar icon states distinguished strictly by shape (03-hub.md §16.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TrayVisualState {
    Idle,
    Running,
    Attention,
    Paused,
    Error,
}

const ICON_SIZE: u32 = 44;

/// Renders a crisp 44×44 (@2x 22pt) tray icon RGBA buffer.
/// - On macOS: strict monochrome template image (black + alpha) so macOS automatically adapts to light/dark menu bars.
/// - On Windows/Linux: high-contrast light glyph with subtle dark outline so it stays visible on both dark & light taskbars.
/// - `running_dim`: toggles gentle 2s breathing brightness for `TrayVisualState::Running`.
#[cfg(test)]
pub fn render_tray_rgba(state: TrayVisualState) -> Vec<u8> {
    render_tray_rgba_ex(state, false)
}

pub fn render_tray_rgba_ex(state: TrayVisualState, running_dim: bool) -> Vec<u8> {
    let w = ICON_SIZE as usize;
    let mut buf = vec![0u8; w * w * 4];

    for py in 0..w {
        for px in 0..w {
            let x = px as f32 + 0.5;
            let y = py as f32 + 0.5;

            let mut alpha = base_glyph_alpha(x, y);

            match state {
                TrayVisualState::Idle => {}
                TrayVisualState::Running => {
                    let cx = 34.5f32;
                    let cy = 34.5f32;
                    let d = ((x - cx).powi(2) + (y - cy).powi(2)).sqrt();
                    // Cutout gap around status dot
                    if d < 7.6 {
                        alpha = 0.0;
                    }
                    let dot = smooth_cov(5.2 - d) * if running_dim { 0.42 } else { 1.0 };
                    alpha = alpha.max(dot);
                }
                TrayVisualState::Attention => {
                    let cx = 34.5f32;
                    let cy = 34.5f32;
                    let d = ((x - cx).powi(2) + (y - cy).powi(2)).sqrt();
                    if d < 8.4 {
                        alpha = 0.0;
                    }
                    let ring = smooth_cov(1.65 - (d - 4.8).abs());
                    alpha = alpha.max(ring);
                }
                TrayVisualState::Paused => {
                    // Across the ribbon, not along it.
                    let dist = dist_to_segment(x, y, 7.5, 7.5, 36.5, 36.5);
                    if dist < 3.6 {
                        alpha = 0.0;
                    }
                    let slash = smooth_cov(1.9 - dist);
                    alpha = alpha.max(slash);
                }
                TrayVisualState::Error => {
                    // Bottom-right exclamation badge (`!`) with cutout
                    let cx = 34.5f32;
                    let cy = 33.5f32;
                    let d = ((x - cx).powi(2) + (y - cy).powi(2)).sqrt();
                    if d < 9.2 {
                        alpha = 0.0;
                    }
                    let stem = smooth_cov(1.8 - dist_to_segment(x, y, 34.5, 26.5, 34.5, 34.0));
                    let dot_d = ((x - 34.5).powi(2) + (y - 38.5).powi(2)).sqrt();
                    let dot = smooth_cov(2.0 - dot_d);
                    alpha = alpha.max(stem).max(dot);
                }
            }

            let a = (alpha.clamp(0.0, 1.0) * 255.0).round() as u8;
            let idx = (py * w + px) * 4;
            #[cfg(target_os = "macos")]
            {
                buf[idx] = 0;
                buf[idx + 1] = 0;
                buf[idx + 2] = 0;
                buf[idx + 3] = a;
            }
            #[cfg(not(target_os = "macos"))]
            {
                // High-contrast light foreground on non-macOS taskbars, with subtle red accent for Error
                if state == TrayVisualState::Error
                    && ((x - 34.5).powi(2) + (y - 33.5).powi(2)).sqrt() < 9.2
                {
                    buf[idx] = 235;
                    buf[idx + 1] = 77;
                    buf[idx + 2] = 61;
                    buf[idx + 3] = a;
                } else {
                    buf[idx] = 242;
                    buf[idx + 1] = 244;
                    buf[idx + 2] = 248;
                    buf[idx + 3] = a;
                }
            }
        }
    }

    buf
}

pub fn build_tray_image_ex(state: TrayVisualState, running_dim: bool) -> Image<'static> {
    Image::new_owned(
        render_tray_rgba_ex(state, running_dim),
        ICON_SIZE,
        ICON_SIZE,
    )
}

/// The Hub's mark: an H whose ribbon runs from the foot of the left pillar to the head of the right one and passes
/// over both with a gap. Same drawing as `tools/icons/hub-mark.svg`, 28 px high in the 44 px picture.
fn base_glyph_alpha(x: f32, y: f32) -> f32 {
    const HALF: f32 = 2.75;
    const GAP: f32 = 1.7;
    const LEFT: f32 = 12.0;
    const RIGHT: f32 = 32.0;
    const TOP: f32 = 10.0;
    const BOTTOM: f32 = 34.0;
    let ribbon = dist_to_ribbon(x, y, (LEFT, BOTTOM), (RIGHT, TOP));
    let left = dist_to_segment(x, y, LEFT, TOP, LEFT, 22.0);
    let right = dist_to_segment(x, y, RIGHT, 22.0, RIGHT, BOTTOM);
    let pillars = smooth_cov(HALF - left.min(right)).min(smooth_cov(ribbon - HALF - GAP));
    smooth_cov(HALF - ribbon).max(pillars)
}

/// Distance to the S-shaped band from `foot` to `head`: straight ends joined by a cubic curve.
fn dist_to_ribbon(x: f32, y: f32, foot: (f32, f32), head: (f32, f32)) -> f32 {
    const STEPS: usize = 14;
    let mid = (foot.1 + head.1) / 2.0;
    let (from, to) = (foot.1 - 3.5, head.1 + 3.5);
    let at = |t: f32| {
        let u = 1.0 - t;
        let (a, b, c, d) = (u * u * u, 3.0 * u * u * t, 3.0 * u * t * t, t * t * t);
        (
            (a + b) * foot.0 + (c + d) * head.0,
            a * from + (b + c) * mid + d * to,
        )
    };
    let mut best = dist_to_segment(x, y, foot.0, foot.1, foot.0, from)
        .min(dist_to_segment(x, y, head.0, to, head.0, head.1));
    let mut last = at(0.0);
    for i in 1..=STEPS {
        let next = at(i as f32 / STEPS as f32);
        best = best.min(dist_to_segment(x, y, last.0, last.1, next.0, next.1));
        last = next;
    }
    best
}

fn dist_to_segment(px: f32, py: f32, ax: f32, ay: f32, bx: f32, by: f32) -> f32 {
    let pax = px - ax;
    let pay = py - ay;
    let bax = bx - ax;
    let bay = by - ay;
    let h = ((pax * bax + pay * bay) / (bax * bax + bay * bay).max(1e-6)).clamp(0.0, 1.0);
    ((pax - bax * h).powi(2) + (pay - bay * h).powi(2)).sqrt()
}

fn smooth_cov(signed_dist: f32) -> f32 {
    (signed_dist + 0.5).clamp(0.0, 1.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_five_distinct_tray_icons_and_breathing_frame() {
        let idle = render_tray_rgba(TrayVisualState::Idle);
        let running = render_tray_rgba(TrayVisualState::Running);
        let running_dim = render_tray_rgba_ex(TrayVisualState::Running, true);
        let attention = render_tray_rgba(TrayVisualState::Attention);
        let paused = render_tray_rgba(TrayVisualState::Paused);
        let error = render_tray_rgba(TrayVisualState::Error);

        assert_eq!(idle.len(), (ICON_SIZE * ICON_SIZE * 4) as usize);
        assert_ne!(idle, running);
        assert_ne!(running, running_dim);
        assert_ne!(running, attention);
        assert_ne!(idle, paused);
        assert_ne!(attention, paused);
        assert_ne!(error, idle);
        assert_ne!(error, attention);
        assert_ne!(error, paused);

        #[cfg(target_os = "macos")]
        {
            // Template icon on macOS must stay strictly monochrome (RGB == 0 everywhere)
            for chunk in idle.as_chunks::<4>().0 {
                assert_eq!(chunk[0], 0);
                assert_eq!(chunk[1], 0);
                assert_eq!(chunk[2], 0);
            }
        }
    }
}
