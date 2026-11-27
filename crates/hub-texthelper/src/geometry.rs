use crate::{CaptureKind, DisplayCandidate, DisplayGeometry};
use hub_proto::TextHelperRect;

/// Maximum allowed aspect-ratio difference when matching a remote stream frame to an active display (03-hub.md §15).
pub const ASPECT_RATIO_TOLERANCE: f64 = 0.005;
/// Maximum allowed physical-pixel drift when verifying an enrolled capture frame against live displays (appendix-a B4).
pub const CAPTURE_FRAME_EPSILON: f64 = 0.001;
/// Maximum allowed backing-scale delta across displays before logical-to-pixel mapping risks overlapping (P1-19).
pub const MIXED_DPI_SCALE_EPSILON: f64 = 0.001;
pub const MAX_COORD_DIMENSION: f64 = 32_768.0;

/// Returns `true` if active displays have inconsistent backing scales (delta > `0.001`) or
/// invalid/anisotropic scales where logical-origin multiplication could overlap across screens.
pub fn has_mixed_dpi_scales(displays: &[DisplayGeometry]) -> bool {
    let Some(first) = displays.first() else {
        return false;
    };
    for d in displays {
        if !d.scale_x.is_finite()
            || !d.scale_y.is_finite()
            || d.scale_x <= 0.0
            || d.scale_y <= 0.0
            || (d.scale_x - d.scale_y).abs() > MIXED_DPI_SCALE_EPSILON
        {
            return true;
        }
        if (d.scale_x - first.scale_x).abs() > MIXED_DPI_SCALE_EPSILON
            || (d.scale_y - first.scale_y).abs() > MIXED_DPI_SCALE_EPSILON
        {
            return true;
        }
    }
    false
}

/// Computes the union bounding box of all active displays in global physical pixels.
pub fn compute_desktop_rect(displays: &[DisplayGeometry]) -> Option<TextHelperRect> {
    let first = displays.first()?;
    let mut min_x = first.physical_frame.x;
    let mut min_y = first.physical_frame.y;
    let mut max_x = first.physical_frame.x + first.physical_frame.width;
    let mut max_y = first.physical_frame.y + first.physical_frame.height;

    for d in &displays[1..] {
        min_x = min_x.min(d.physical_frame.x);
        min_y = min_y.min(d.physical_frame.y);
        max_x = max_x.max(d.physical_frame.x + d.physical_frame.width);
        max_y = max_y.max(d.physical_frame.y + d.physical_frame.height);
    }

    Some(TextHelperRect {
        x: min_x,
        y: min_y,
        width: (max_x - min_x).max(0.0),
        height: (max_y - min_y).max(0.0),
    })
}

/// Checks whether two non-zero dimensions match in aspect ratio within `ASPECT_RATIO_TOLERANCE` (±0.005).
pub fn aspect_ratio_matches(w1: f64, h1: f64, w2: f64, h2: f64) -> bool {
    if !w1.is_finite()
        || !h1.is_finite()
        || !w2.is_finite()
        || !h2.is_finite()
        || w1 <= 0.0
        || h1 <= 0.0
        || w2 <= 0.0
        || h2 <= 0.0
    {
        return false;
    }
    let r1 = w1 / h1;
    let r2 = w2 / h2;
    (r1 - r2).abs() <= ASPECT_RATIO_TOLERANCE
}

/// Returns all active displays (and whole-desktop union if multi-display) matching the requested
/// stream size by exact pixel dimensions or aspect ratio within `±0.005`.
/// Exact pixel matches and requested `display_id` matches are ordered first.
pub fn match_display_candidates(
    displays: &[DisplayGeometry],
    requested_display_id: u32,
    frame_width: u32,
    frame_height: u32,
) -> Vec<DisplayCandidate> {
    if displays.is_empty() || frame_width == 0 || frame_height == 0 {
        return Vec::new();
    }

    let fw = f64::from(frame_width);
    let fh = f64::from(frame_height);
    let mut candidates = Vec::new();

    for d in displays {
        let exact = d.pixels_width == frame_width && d.pixels_height == frame_height;
        let ratio_ok =
            aspect_ratio_matches(d.physical_frame.width, d.physical_frame.height, fw, fh);
        if exact || ratio_ok {
            candidates.push((
                exact,
                d.display_id == requested_display_id || (requested_display_id == 0 && d.is_main),
                DisplayCandidate {
                    capture_kind: CaptureKind::Monitor,
                    display_id: Some(d.display_id),
                    label: d.label.clone(),
                    physical_frame: d.physical_frame,
                    bounds_pt: Some(d.bounds_pt),
                    scale_x: d.scale_x,
                    scale_y: d.scale_y,
                    pixels_width: d.pixels_width,
                    pixels_height: d.pixels_height,
                },
            ));
        }
    }

    // Also include whole-desktop union when multiple displays exist and its aspect ratio matches.
    if displays.len() > 1
        && let Some(desktop) = compute_desktop_rect(displays)
    {
        let exact = (desktop.width - fw).abs() < 0.5 && (desktop.height - fh).abs() < 0.5;
        let ratio_ok = aspect_ratio_matches(desktop.width, desktop.height, fw, fh);
        if exact || ratio_ok {
            let avg_scale = displays.first().map(|d| d.scale_x).unwrap_or(1.0);
            candidates.push((
                exact,
                false,
                DisplayCandidate {
                    capture_kind: CaptureKind::Desktop,
                    display_id: None,
                    label: format!(
                        "All Displays ({}×{})",
                        desktop.width as u32, desktop.height as u32
                    ),
                    physical_frame: desktop,
                    bounds_pt: None,
                    scale_x: avg_scale,
                    scale_y: avg_scale,
                    pixels_width: desktop.width.round().max(1.0) as u32,
                    pixels_height: desktop.height.round().max(1.0) as u32,
                },
            ));
        }
    }

    // Sort: exact pixel match first, then requested display / main display first.
    candidates.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| b.1.cmp(&a.1)));
    candidates.into_iter().map(|(_, _, c)| c).collect()
}

/// Checks whether two rectangles agree on all 4 coordinates within `CAPTURE_FRAME_EPSILON` (0.001).
pub fn rect_matches_within(a: TextHelperRect, b: TextHelperRect, eps: f64) -> bool {
    (a.x - b.x).abs() <= eps
        && (a.y - b.y).abs() <= eps
        && (a.width - b.width).abs() <= eps
        && (a.height - b.height).abs() <= eps
}

/// Converts a macOS screen-point rectangle (global top-left points) to global physical pixels
/// using the containing display's backing scale (handles 1x, 2x Retina, and multi-display offsets).
pub fn map_point_rect_to_physical_px(
    rect_pt: TextHelperRect,
    displays: &[DisplayGeometry],
) -> Option<TextHelperRect> {
    if !rect_pt.x.is_finite()
        || !rect_pt.y.is_finite()
        || !rect_pt.width.is_finite()
        || !rect_pt.height.is_finite()
        || rect_pt.width < 0.0
        || rect_pt.height <= 0.0
    {
        return None;
    }

    let center_x = rect_pt.x + rect_pt.width * 0.5;
    let center_y = rect_pt.y + rect_pt.height * 0.5;

    let display = displays
        .iter()
        .find(|d| {
            center_x >= d.bounds_pt.x
                && center_x <= d.bounds_pt.x + d.bounds_pt.width
                && center_y >= d.bounds_pt.y
                && center_y <= d.bounds_pt.y + d.bounds_pt.height
        })
        .or_else(|| {
            displays.iter().find(|d| {
                let right = rect_pt.x + rect_pt.width.max(1.0);
                let bottom = rect_pt.y + rect_pt.height;
                right > d.bounds_pt.x
                    && rect_pt.x < d.bounds_pt.x + d.bounds_pt.width
                    && bottom > d.bounds_pt.y
                    && rect_pt.y < d.bounds_pt.y + d.bounds_pt.height
            })
        })?;

    let rel_x_px = (rect_pt.x - display.bounds_pt.x) * display.scale_x;
    let rel_y_px = (rect_pt.y - display.bounds_pt.y) * display.scale_y;
    Some(TextHelperRect {
        x: display.physical_frame.x + rel_x_px,
        y: display.physical_frame.y + rel_y_px,
        width: rect_pt.width * display.scale_x,
        height: rect_pt.height * display.scale_y,
    })
}

/// Maps a global physical-pixel rectangle into remote capture framebuffer pixels `[0..out_w, 0..out_h]`,
/// matching appendix-a B4 and HarmonyOS `RemoteTextHelperWirePolicy.ets:42-54` invariants strictly:
/// - Rejects non-finite values, `width < 0`, `height <= 0`, or dimensions > 32768.
/// - Clips to `capture_frame` (treating zero-width caret as width >= 1 so carets survive).
/// - Scales to `(out_width, out_height)` and guarantees `x >= 0`, `y >= 0`,
///   `x + width.max(1.0) <= out_width`, `y + height <= out_height`.
pub fn map_rect_to_capture_px(
    raw: TextHelperRect,
    capture_frame: TextHelperRect,
    out_width: u32,
    out_height: u32,
) -> Option<TextHelperRect> {
    if !raw.x.is_finite()
        || !raw.y.is_finite()
        || !raw.width.is_finite()
        || !raw.height.is_finite()
        || raw.width < 0.0
        || raw.height <= 0.0
        || raw.width > MAX_COORD_DIMENSION
        || raw.height > MAX_COORD_DIMENSION
    {
        return None;
    }

    if capture_frame.width <= 0.0
        || capture_frame.height <= 0.0
        || out_width == 0
        || out_height == 0
    {
        return None;
    }

    let fx = capture_frame.x;
    let fy = capture_frame.y;
    let fx_right = fx + capture_frame.width;
    let fy_bottom = fy + capture_frame.height;

    let raw_right = raw.x + raw.width.max(1.0);
    let raw_bottom = raw.y + raw.height;

    // Must intersect capture_frame
    let clip_left = raw.x.max(fx);
    let clip_top = raw.y.max(fy);
    let clip_right = raw_right.min(fx_right);
    let clip_bottom = raw_bottom.min(fy_bottom);

    if clip_right <= clip_left || clip_bottom <= clip_top {
        return None;
    }

    let ow = f64::from(out_width);
    let oh = f64::from(out_height);
    let sx = ow / capture_frame.width;
    let sy = oh / capture_frame.height;

    let mut px = ((clip_left - fx) * sx).clamp(0.0, (ow - 1.0).max(0.0));
    let py = ((clip_top - fy) * sy).clamp(0.0, (oh - 1.0).max(0.0));
    let mut pw = ((clip_right - clip_left) * sx).max(1.0);
    let ph = ((clip_bottom - clip_top) * sy).max(1.0).min(oh - py);

    if px + pw > ow {
        pw = (ow - px).max(1.0);
        if px + pw > ow {
            px = (ow - pw).max(0.0);
        }
    }

    if ph <= 0.0 || px < 0.0 || py < 0.0 || px + pw.max(1.0) > ow || py + ph > oh {
        return None;
    }

    Some(TextHelperRect {
        x: px,
        y: py,
        width: pw,
        height: ph,
    })
}
