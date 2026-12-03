//! Which user message the transcript pins to its top. Pure Rust.
//!
//! The transcript is one section per user message (its head row). While the
//! list's top row is inside a section whose head has scrolled up, that head is
//! drawn pinned over the top of the viewport; as the next section's head
//! arrives under the pinned copy it pushes the copy up and takes over, the
//! classic sticky section header. Everything here is O(log sections).

/// The pinned head and how far the next head has pushed it up.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Pinned {
    /// Display row of the pinned user message.
    pub head: usize,
    /// Vertical shift of the pinned copy in px, `<= 0`: the next head pushes
    /// it up as it reaches the copy's bottom edge.
    pub shift: f32,
}

/// The section the row `top_ix` sits in: `(head, next head)`. `heads` is the
/// sorted display rows of the user messages.
#[must_use]
pub fn section(heads: &[usize], top_ix: usize) -> Option<(usize, Option<usize>)> {
    let at = heads.partition_point(|&h| h <= top_ix).checked_sub(1)?;
    Some((heads[at], heads.get(at + 1).copied()))
}

/// What to pin, given the list's top row and its pixel offset into that row,
/// the next head's distance from the viewport top (`None` when far below),
/// and the pinned copy's height. A partially visible head stays pinned until
/// its top edge reaches the viewport top, where the real message takes over.
#[must_use]
pub fn pinned(
    heads: &[usize],
    top_ix: usize,
    top_offset: f32,
    next_head_top: Option<f32>,
    header_h: f32,
) -> Option<Pinned> {
    let (head, _) = section(heads, top_ix)?;
    if head == top_ix && top_offset <= 0.0 {
        return None;
    }
    let shift = next_head_top.map_or(0.0, |y| (y - header_h).min(0.0));
    Some(Pinned { head, shift })
}

#[cfg(test)]
mod tests {
    use super::*;

    const HEADS: [usize; 3] = [2, 10, 20];

    #[test]
    fn nothing_above_the_first_head() {
        assert_eq!(pinned(&HEADS, 0, 0.0, None, 60.0), None);
        assert_eq!(pinned(&HEADS, 1, 0.0, None, 60.0), None);
        assert_eq!(pinned(&[], 5, 0.0, None, 60.0), None);
    }

    #[test]
    fn a_head_still_in_view_at_the_top_is_not_pinned() {
        assert_eq!(pinned(&HEADS, 10, 0.0, None, 60.0), None);
    }

    #[test]
    fn a_partly_visible_head_stays_pinned_until_its_top_reaches_the_viewport() {
        for offset in [0.01, 1.0, 480.0, 1200.0] {
            assert_eq!(
                pinned(&HEADS, 10, offset, None, 60.0),
                Some(Pinned {
                    head: 10,
                    shift: 0.0
                })
            );
        }
        assert_eq!(pinned(&HEADS, 10, 0.0, None, 60.0), None);
        assert_eq!(pinned(&HEADS, 10, -0.01, None, 60.0), None);
        assert_eq!(pinned(&[0], 0, 0.0, None, 32.0), None);
        assert_eq!(pinned(&[0], 0, 0.01, None, 32.0).unwrap().head, 0);
    }

    #[test]
    fn the_section_head_pins_once_scrolled_into() {
        let pin = |ix| pinned(&HEADS, ix, 0.0, None, 60.0).map(|p| p.head);
        assert_eq!(pin(2), None);
        assert_eq!(pin(3), Some(2));
        assert_eq!(pin(9), Some(2));
        assert_eq!(pin(11), Some(10));
        assert_eq!(pin(15), Some(10));
        assert_eq!(pin(500), Some(20));
    }

    #[test]
    fn the_next_head_pushes_the_pinned_copy_up_then_takes_over() {
        // Far below: no push.
        assert_eq!(
            pinned(&HEADS, 8, 0.0, Some(300.0), 60.0).unwrap().shift,
            0.0
        );
        // Touching the copy's bottom edge: still no push.
        assert_eq!(pinned(&HEADS, 8, 0.0, Some(60.0), 60.0).unwrap().shift, 0.0);
        // Under the copy: pushed up by the overlap.
        let p = pinned(&HEADS, 9, 0.0, Some(25.0), 60.0).unwrap();
        assert_eq!((p.head, p.shift), (2, -35.0));
        // The next head reaches the top: it is the section now, and is
        // itself in view, so nothing is pinned until its row scrolls past.
        assert_eq!(pinned(&HEADS, 10, 0.0, None, 60.0), None);
        assert_eq!(pinned(&HEADS, 11, 0.0, Some(400.0), 60.0).unwrap().head, 10);
    }

    #[test]
    fn scrolling_up_hands_back_to_the_previous_head() {
        assert_eq!(section(&HEADS, 10), Some((10, Some(20))));
        assert_eq!(section(&HEADS, 9), Some((2, Some(10))));
        assert_eq!(section(&HEADS, 25), Some((20, None)));
        assert_eq!(section(&HEADS, 1), None);
    }
}
