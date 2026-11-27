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
                    let dist = dist_to_segment(x, y, 7.5, 36.5, 36.5, 7.5);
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

fn base_glyph_alpha(x: f32, y: f32) -> f32 {
    // Outer rounded square frame centered at (22, 22), half-extent 15.0, corner radius 5.5, stroke 3.0
    let box_sdf = rounded_box_sdf(x - 22.0, y - 22.0, 15.0, 13.0, 5.5);
    let frame = smooth_cov(1.65 - box_sdf.abs());

    // Inner `>` chevron on left
    let chev1 = smooth_cov(1.65 - dist_to_segment(x, y, 13.5, 16.5, 19.5, 22.0));
    let chev2 = smooth_cov(1.65 - dist_to_segment(x, y, 19.5, 22.0, 13.5, 27.5));

    // Inner `_` underscore on right
    let bar = smooth_cov(1.65 - dist_to_segment(x, y, 22.5, 27.5, 30.5, 27.5));

    frame.max(chev1).max(chev2).max(bar)
}

fn rounded_box_sdf(px: f32, py: f32, bx: f32, by: f32, r: f32) -> f32 {
    let qx = px.abs() - (bx - r);
    let qy = py.abs() - (by - r);
    let out = (qx.max(0.0).powi(2) + qy.max(0.0).powi(2)).sqrt();
    let inside = qx.max(qy).min(0.0);
    out + inside - r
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
