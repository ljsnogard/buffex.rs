use crate::reader_::{TrBuffRead, TrBuffTryRead};

pub trait IntoBuffTryRead<T = u8> {
    type IntoBuff: TrBuffTryRead<T>;

    fn into_buff_try_read(self) -> Self::IntoBuff;
}

pub trait IntoBuffRead<T = u8>
where
    Self: IntoBuffTryRead<T>,
    Self::IntoBuff: TrBuffRead<T>,
{
    fn into_buff_read(self) -> Self::IntoBuff;
}

impl<B, T> IntoBuffTryRead<T> for B
where
    B: TrBuffTryRead<T>,
{
    type IntoBuff = Self;

    fn into_buff_try_read(self) -> Self::IntoBuff {
        self
    }
}

impl<B, T> IntoBuffRead<T> for B
where
    B: TrBuffRead<T>,
{
    fn into_buff_read(self) -> Self::IntoBuff {
        self
    }
}
