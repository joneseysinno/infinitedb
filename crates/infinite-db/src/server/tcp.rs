//! Length-prefixed frames. The payload is the versioned codec, not bincode.

use std::io::{self, Read, Write};

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use super::api::{Request, Response};
use super::codec::{self, FRAME_PREALLOC, MAX_FRAME};

pub fn write_request<W: Write>(sink: &mut W, request: &Request) -> io::Result<()> {
    codec::write_payload(sink, &codec::encode_request(request)?)
}

pub fn read_request<R: Read>(src: &mut R) -> io::Result<Request> {
    codec::decode_request(&codec::read_payload(src)?)
}

pub fn write_response<W: Write>(sink: &mut W, response: &Response) -> io::Result<()> {
    codec::write_payload(sink, &codec::encode_response(response)?)
}

pub fn read_response<R: Read>(src: &mut R) -> io::Result<Response> {
    codec::decode_response(&codec::read_payload(src)?)
}

pub async fn write_request_async<W: AsyncWrite + Unpin>(
    sink: &mut W,
    request: &Request,
) -> io::Result<()> {
    write_async(sink, &codec::encode_request(request)?).await
}

pub async fn read_request_async<R: AsyncRead + Unpin>(src: &mut R) -> io::Result<Request> {
    codec::decode_request(&read_async(src).await?)
}

pub async fn write_response_async<W: AsyncWrite + Unpin>(
    sink: &mut W,
    response: &Response,
) -> io::Result<()> {
    write_async(sink, &codec::encode_response(response)?).await
}

pub async fn read_response_async<R: AsyncRead + Unpin>(src: &mut R) -> io::Result<Response> {
    codec::decode_response(&read_async(src).await?)
}

async fn write_async<W: AsyncWrite + Unpin>(sink: &mut W, payload: &[u8]) -> io::Result<()> {
    if payload.len() > MAX_FRAME {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "frame exceeds 64 MiB",
        ));
    }
    sink.write_all(&(payload.len() as u64).to_le_bytes())
        .await?;
    sink.write_all(payload).await?;
    sink.flush().await
}

async fn read_async<R: AsyncRead + Unpin>(src: &mut R) -> io::Result<Vec<u8>> {
    let mut len_buf = [0u8; 8];
    src.read_exact(&mut len_buf).await?;
    let len = u64::from_le_bytes(len_buf) as usize;
    if len > MAX_FRAME {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "frame exceeds 64 MiB",
        ));
    }
    // Grow with the bytes that arrive instead of trusting the prefix.
    let mut payload = Vec::with_capacity(len.min(FRAME_PREALLOC));
    src.take(len as u64).read_to_end(&mut payload).await?;
    if payload.len() != len {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "frame ended before its length",
        ));
    }
    Ok(payload)
}
