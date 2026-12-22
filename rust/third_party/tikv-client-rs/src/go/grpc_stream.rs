//! A bidirectional gRPC stream on the embedder's own HTTP/2 connection:
//! grpc-go's `clientStream` over its `http2Client`. The caller writes and
//! reads length-prefixed messages on the `h2` stream itself, with no request
//! encoder, body pipe or response decoder task between it and the
//! connection. client-go's `batchSendLoop` writes each `BatchCommandsRequest`
//! to its stream the same way, and its `batchRecvLoop` reads the responses.

use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::task::{Context, Poll};

use bytes::{Buf, BufMut, Bytes, BytesMut};
use futures::future::{poll_fn, BoxFuture};
use futures::Stream;
use tonic::codegen::http;
use tonic::Status;

/// A stream an embedder's channel opened: the request's send half, and its
/// response (headers, then the body) to come.
pub struct RawStream {
    pub send: h2::SendStream<Bytes>,
    pub response: h2::client::ResponseFuture,
}

/// Opens a [`RawStream`] for a request whose URI carries only the method's
/// path; the embedder adds its connection's scheme and authority.
pub type RawOpen = BoxFuture<'static, Result<RawStream, Status>>;

/// gRPC's message prefix: one compression flag byte, then the length (u32,
/// big-endian).
const PREFIX_LEN: usize = 5;

/// The client's half that writes messages (grpc-go `clientStream.SendMsg`).
pub(crate) struct GrpcWriter {
    send: h2::SendStream<Bytes>,
    buf: BytesMut,
}

impl GrpcWriter {
    pub(crate) fn new(send: h2::SendStream<Bytes>) -> Self {
        Self { send, buf: BytesMut::new() }
    }

    /// Encodes `message` with its gRPC prefix and hands it to the stream once
    /// the stream has send capacity: a peer that stops reading holds the
    /// writer here (HTTP/2 flow control), as grpc-go's writer waits on its
    /// stream quota, instead of the frames piling up in memory.
    pub(crate) async fn write<M: prost::Message>(&mut self, message: &M) -> Result<(), Status> {
        let len = message.encoded_len();
        let prefix_len = u32::try_from(len)
            .map_err(|_| Status::resource_exhausted(format!("message of {len} bytes exceeds the gRPC limit")))?;
        self.buf.reserve(PREFIX_LEN + len);
        self.buf.put_u8(0);
        self.buf.put_u32(prefix_len);
        message
            .encode(&mut self.buf)
            .map_err(|error| Status::internal(error.to_string()))?;
        let frame = self.buf.split().freeze();
        if self.send.capacity() == 0 {
            self.send.reserve_capacity(frame.len());
            while self.send.capacity() == 0 {
                match poll_fn(|cx| self.send.poll_capacity(cx)).await {
                    Some(Ok(_)) => {}
                    Some(Err(error)) => return Err(h2_status(error)),
                    None => return Err(Status::unavailable("the stream closed while waiting to send")),
                }
            }
        }
        self.send.send_data(frame, false).map_err(h2_status)
    }
}

enum ReaderState {
    Headers(h2::client::ResponseFuture),
    Body(h2::RecvStream),
    Trailers(h2::RecvStream),
    Done,
}

/// The headers a raw stream's request carries beside the caller's metadata
/// (grpc-go's `http2Client.createHeaderFields`): a gRPC call, trailers
/// expected, gzip accepted for responses as tonic's and grpc-go's clients
/// accept it.
pub(crate) fn grpc_request_headers(headers: &mut http::HeaderMap) {
    headers.insert(http::header::CONTENT_TYPE, http::HeaderValue::from_static("application/grpc"));
    headers.insert(http::header::TE, http::HeaderValue::from_static("trailers"));
    headers.insert("grpc-accept-encoding", http::HeaderValue::from_static("gzip"));
}

/// The client's half that reads messages (grpc-go `clientStream.RecvMsg`):
/// the response's headers, its length-prefixed messages, then the gRPC
/// status in its trailers (or in its headers, for a trailers-only answer).
pub(crate) struct GrpcReader<M> {
    state: ReaderState,
    buf: BytesMut,
    max_message_size: usize,
    /// The response's `grpc-encoding` is gzip: its compressed messages are.
    gzip: bool,
    message: PhantomData<fn() -> M>,
}

impl<M> GrpcReader<M> {
    pub(crate) fn new(response: h2::client::ResponseFuture, max_message_size: usize) -> Self {
        Self { state: ReaderState::Headers(response), buf: BytesMut::new(), max_message_size, gzip: false, message: PhantomData }
    }
}

/// The next whole message in `buf`, if one has arrived; a compressed one is
/// gunzipped when the response's encoding is gzip.
fn decode_buffered<M: prost::Message + Default>(
    buf: &mut BytesMut,
    max_message_size: usize,
    gzip: bool,
) -> Option<Result<M, Status>> {
    if buf.len() < PREFIX_LEN {
        return None;
    }
    let compressed = buf[0];
    let len = u32::from_be_bytes([buf[1], buf[2], buf[3], buf[4]]) as usize;
    if len > max_message_size {
        return Some(Err(Status::out_of_range(format!(
            "decoded message length too large: found {len} bytes, the limit is: {max_message_size} bytes"
        ))));
    }
    if buf.len() < PREFIX_LEN + len {
        return None;
    }
    buf.advance(PREFIX_LEN);
    let message = buf.split_to(len).freeze();
    if compressed == 0 {
        return Some(M::decode(message).map_err(|error| Status::internal(error.to_string())));
    }
    if !gzip {
        return Some(Err(Status::internal("a compressed message on a stream without grpc-encoding")));
    }
    let mut plain = Vec::new();
    let read = std::io::Read::read_to_end(
        &mut std::io::Read::take(flate2::read::GzDecoder::new(&message[..]), (max_message_size as u64).saturating_add(1)),
        &mut plain,
    );
    match read {
        Err(error) => Some(Err(Status::internal(format!("gzip decompression failed: {error}")))),
        Ok(len) if len > max_message_size => Some(Err(Status::out_of_range(format!(
            "decompressed message length too large: the limit is {max_message_size} bytes"
        )))),
        Ok(_) => Some(M::decode(&plain[..]).map_err(|error| Status::internal(error.to_string()))),
    }
}

impl<M: prost::Message + Default> Stream for GrpcReader<M> {
    type Item = Result<M, Status>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        loop {
            match &mut this.state {
                ReaderState::Headers(response) => match Pin::new(response).poll(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Err(error)) => {
                        this.state = ReaderState::Done;
                        return Poll::Ready(Some(Err(h2_status(error))));
                    }
                    Poll::Ready(Ok(response)) => {
                        let (parts, body) = response.into_parts();
                        if parts.status != http::StatusCode::OK {
                            this.state = ReaderState::Done;
                            return Poll::Ready(Some(Err(Status::unknown(format!(
                                "grpc stream answered with HTTP status {}",
                                parts.status
                            )))));
                        }
                        // A trailers-only answer: the status is in the headers.
                        if let Some(status) = Status::from_header_map(&parts.headers) {
                            this.state = ReaderState::Done;
                            return Poll::Ready((status.code() != tonic::Code::Ok).then_some(Err(status)));
                        }
                        this.gzip = parts.headers.get("grpc-encoding").is_some_and(|encoding| encoding == "gzip");
                        this.state = ReaderState::Body(body);
                    }
                },
                ReaderState::Body(body) => {
                    if let Some(message) = decode_buffered(&mut this.buf, this.max_message_size, this.gzip) {
                        if message.is_err() {
                            this.state = ReaderState::Done;
                        }
                        return Poll::Ready(Some(message));
                    }
                    match body.poll_data(cx) {
                        Poll::Pending => return Poll::Pending,
                        Poll::Ready(Some(Ok(chunk))) => {
                            // Read: the peer may send as much again.
                            let _ = body.flow_control().release_capacity(chunk.len());
                            this.buf.extend_from_slice(&chunk);
                        }
                        Poll::Ready(Some(Err(error))) => {
                            this.state = ReaderState::Done;
                            return Poll::Ready(Some(Err(h2_status(error))));
                        }
                        Poll::Ready(None) => {
                            let ReaderState::Body(body) = std::mem::replace(&mut this.state, ReaderState::Done) else {
                                unreachable!("in the body state")
                            };
                            this.state = ReaderState::Trailers(body);
                        }
                    }
                }
                ReaderState::Trailers(body) => {
                    let trailers = match body.poll_trailers(cx) {
                        Poll::Pending => return Poll::Pending,
                        Poll::Ready(trailers) => trailers,
                    };
                    this.state = ReaderState::Done;
                    let status = match trailers {
                        Ok(Some(trailers)) => Status::from_header_map(&trailers)
                            .unwrap_or_else(|| Status::internal("grpc stream trailers carry no grpc-status")),
                        Ok(None) => Status::internal("grpc stream ended without trailers"),
                        Err(error) => h2_status(error),
                    };
                    if status.code() == tonic::Code::Ok && !this.buf.is_empty() {
                        return Poll::Ready(Some(Err(Status::internal("grpc stream ended inside a message"))));
                    }
                    return Poll::Ready((status.code() != tonic::Code::Ok).then_some(Err(status)));
                }
                ReaderState::Done => return Poll::Ready(None),
            }
        }
    }
}

/// An `h2` error as the gRPC status tonic reports for it (a reset stream or
/// a GOAWAY by its reason, a broken connection as unavailable).
fn h2_status(error: h2::Error) -> Status {
    Status::from_error(Box::new(error))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(message: &[u8]) -> BytesMut {
        let mut buf = BytesMut::new();
        buf.put_u8(0);
        buf.put_u32(message.len() as u32);
        buf.extend_from_slice(message);
        buf
    }

    type Get = crate::proto::kvrpcpb::GetResponse;

    /// A message split across the prefix waits for the rest, then decodes;
    /// two in one buffer come out one at a time.
    #[test]
    fn buffered_messages_decode_whole_and_in_order() {
        use prost::Message as _;
        let first = crate::proto::kvrpcpb::GetResponse { value: b"a".to_vec(), ..Default::default() };
        let second = crate::proto::kvrpcpb::GetResponse { value: b"bc".to_vec(), ..Default::default() };
        let mut both = frame(&first.encode_to_vec());
        both.extend_from_slice(&frame(&second.encode_to_vec()));
        let mut buf = both.split_to(3);
        assert!(decode_buffered::<Get>(&mut buf, usize::MAX, false).is_none());
        buf.extend_from_slice(&both);
        assert_eq!(decode_buffered::<Get>(&mut buf, usize::MAX, false).unwrap().unwrap(), first);
        assert_eq!(decode_buffered::<Get>(&mut buf, usize::MAX, false).unwrap().unwrap(), second);
        assert!(decode_buffered::<Get>(&mut buf, usize::MAX, false).is_none());
    }

    /// A length over the client's decoding limit fails as tonic's does.
    #[test]
    fn a_message_over_the_decoding_limit_is_out_of_range() {
        let error = decode_buffered::<Get>(&mut frame(&[0; 8]), 4, false).unwrap().unwrap_err();
        assert_eq!(error.code(), tonic::Code::OutOfRange);
    }

    /// A gzip-compressed message on a gzip stream decodes.
    #[test]
    fn a_gzip_message_decodes_on_a_gzip_stream() {
        use prost::Message as _;
        use std::io::Write as _;
        let message = crate::proto::kvrpcpb::GetResponse { value: b"zipped".to_vec(), ..Default::default() };
        let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        gz.write_all(&message.encode_to_vec()).unwrap();
        let mut buf = frame(&gz.finish().unwrap());
        buf[0] = 1;
        assert_eq!(decode_buffered::<Get>(&mut buf, usize::MAX, true).unwrap().unwrap(), message);
    }

    /// A compressed message on a stream that asked for none is an error, not
    /// garbage decoded as protobuf.
    #[test]
    fn a_compressed_message_is_rejected() {
        let mut buf = frame(&[]);
        buf[0] = 1;
        assert_eq!(decode_buffered::<Get>(&mut buf, usize::MAX, false).unwrap().unwrap_err().code(), tonic::Code::Internal);
    }
}
