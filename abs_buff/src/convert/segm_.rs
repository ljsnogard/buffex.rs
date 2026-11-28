use crate::buffer::{TrSegmMut, TrSegmRef};

pub trait IntoSegmRef<'a, T = u8> {
    type IntoSegmRef: TrSegmRef<'a, T>;

    fn into_segm_ref(self) -> Self::IntoSegmRef;
}

pub trait IntoSegmMut<'a, T = u8> {
    type IntoSegmMut: TrSegmMut<'a, T>;

    fn into_segm_mut(self) -> Self::IntoSegmMut;
}

// == ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ====
// Fundamental implement (refective)
// == ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ====

impl<'a, S, T> IntoSegmRef<'a, T> for S
where
    S: TrSegmRef<'a, T>,
{
    type IntoSegmRef = Self;

    fn into_segm_ref(self) -> Self::IntoSegmRef {
        self
    }
}

impl<'a, S, T> IntoSegmMut<'a, T> for S
where
    S: TrSegmMut<'a, T>,
{
    type IntoSegmMut = Self;

    fn into_segm_mut(self) -> Self::IntoSegmMut {
        self
    }
}
