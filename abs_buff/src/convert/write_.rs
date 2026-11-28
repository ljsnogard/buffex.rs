use crate::writer_::{TrBuffFlush, TrBuffTryFlush, TrBuffTryWrite, TrBuffWrite};

pub trait IntoBuffTryWrite<T = u8> {
    type IntoBuff: TrBuffTryWrite<T>;

    fn into_buff_try_write(self) -> Self::IntoBuff;
}

pub trait IntoBuffWrite<T = u8>
where
    Self: IntoBuffTryWrite<T>,
    Self::IntoBuff: TrBuffWrite<T>,
{
    fn into_buff_write(self) -> Self::IntoBuff;
}

pub trait IntoBuffTryFlush<T = u8>
where
    Self: IntoBuffTryWrite<T>,
    Self::IntoBuff: TrBuffTryFlush<T>,
{
    fn into_buff_try_flush(self) -> Self::IntoBuff;
}

pub trait IntoBuffFlush<T = u8>
where
    Self: IntoBuffTryFlush<T>,
    Self::IntoBuff: TrBuffFlush<T>,
{
    fn into_buff_flush(self) -> Self::IntoBuff;
}

// == ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ====
// Fundamental impl
// == ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ==== ====

impl<B, T> IntoBuffTryWrite<T> for B
where
    B: TrBuffTryWrite<T>,
{
    type IntoBuff = Self;

    fn into_buff_try_write(self) -> Self::IntoBuff {
        self
    }
}

impl<B, T> IntoBuffWrite<T> for B
where
    B: TrBuffWrite<T>,
{
    fn into_buff_write(self) -> Self::IntoBuff {
        self
    }
}

impl<B, T> IntoBuffTryFlush<T> for B
where
    B: TrBuffTryFlush<T>,
{
    fn into_buff_try_flush(self) -> Self::IntoBuff {
        self
    }
}

impl<B, T> IntoBuffFlush<T> for B
where
    B: TrBuffFlush<T>,
{
    fn into_buff_flush(self) -> Self::IntoBuff {
        self
    }
}
