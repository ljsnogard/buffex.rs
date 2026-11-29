use crate::writer_::{TrBuffFlush, TrBuffTryFlush, TrBuffTryWrite, TrBuffWrite};

pub trait IntoBuffTryWrite<T = u8> {
    type IntoBuff: TrBuffTryWrite<T>;

    fn into_buff_try_write(self) -> Self::IntoBuff;
}

pub trait IntoBuffWrite<T = u8> {
    type IntoBuff: TrBuffWrite<T>;

    fn into_buff_write(self) -> Self::IntoBuff;
}

pub trait IntoBuffTryFlush<T = u8> {
    type IntoBuff: TrBuffTryFlush<T>;

    fn into_buff_try_flush(self) -> Self::IntoBuff;
}

pub trait IntoBuffFlush<T = u8> {
    type IntoBuff: TrBuffFlush<T>;

    fn into_buff_flush(self) -> Self::IntoBuff;
}
