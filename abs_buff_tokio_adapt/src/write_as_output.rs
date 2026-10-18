use std::{mem::MaybeUninit, slice};

use abs_buff::{
    error::{TaggedError, WriteErrTag},
    gen_may_cancel_future,
    io::TrOutput,
    x_deps::{abs_cancel, anylr},
};
use abs_cancel::{TrCancellationToken, ok_or::XtOkOr};
use anylr::SomeOf;

pub struct WriteAsOutput<'a, W>(&'a mut W)
where
    W: tokio::io::AsyncWrite + Unpin;

impl<'a, W> WriteAsOutput<'a, W>
where
    W: tokio::io::AsyncWrite + Unpin,
{
    pub const fn new(w: &'a mut W) -> Self {
        WriteAsOutput(w)
    }

    pub fn write_async<'f>(
        &'f mut self,
        source: &'f [MaybeUninit<u8>],
    ) -> OutputWriteAsync<'f, 'f, W> {
        OutputWriteAsync::new(self.0, source)
    }
}

impl<'a, W> TrOutput<u8> for WriteAsOutput<'a, W>
where
    W: tokio::io::AsyncWrite + Unpin,
{
    type WriteAsync<'f> = OutputWriteAsync<'f, 'f, W> where Self: 'f, u8: 'f;
    type Err = TaggedError<std::io::Error, WriteErrTag>;

    #[inline]
    fn write_async<'f>(
        &'f mut self,
        source: &'f [MaybeUninit<u8>],
    ) -> Self::WriteAsync<'f> {
        WriteAsOutput::write_async(self, source)
    }
}

#[gen_may_cancel_future(OutputWrite, pub)]
async fn output_write_impl_async_<'f, W, C>(
    output: &'f mut W,
    source: &'f [MaybeUninit<u8>],
    token: C,
) -> SomeOf<usize, TaggedError<std::io::Error, WriteErrTag>>
where
    W: tokio::io::AsyncWrite + Unpin,
    C: TrCancellationToken,
{
    let size = source.len();
    let buff = source.as_ptr() as *const _ as *const u8;
    let buff = unsafe { slice::from_raw_parts(buff, size) };
    // 与读方向对称：`OkOr` 先 poll 设备写。设备已接收的字节必须如实回报，
    // 只有设备仍 Pending（尚未写出任何字节）时才允许取消胜出。
    let got = <W as tokio::io::AsyncWriteExt>::write(output, buff)
        .ok_or(token.cancellation())
        .await;
    match got {
        Result::Ok(Result::Ok(n)) => SomeOf::new_left(n),
        Result::Ok(Result::Err(e)) => SomeOf::new_right((e, WriteErrTag::Propagated).into()),
        Result::Err(_) => SomeOf::new_right(TaggedError::new(
            std::io::Error::new(std::io::ErrorKind::Interrupted, "write cancelled by token"),
            WriteErrTag::Cancelled,
        )),
    }
}
