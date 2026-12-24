//! A codec for messages that the caller has already encoded.

use std::cell::Cell;

use bytes::Bytes;
use trevrpc::codec::{Decode, DecodeError, Encode, EncodeError};

/// Passes encoded messages through.
#[derive(Clone, Copy)]
pub struct Raw;

/// An encoded request message. Encoding takes the buffer out of it, since [`Encode`] borrows the
/// message and would otherwise have to copy it.
pub struct Outgoing(Cell<Vec<u8>>);

impl Outgoing {
    pub const fn new(body: Vec<u8>) -> Self {
        Self(Cell::new(body))
    }
}

impl Encode<Outgoing> for Raw {
    fn encode(&self, message: &Outgoing) -> Result<Vec<u8>, EncodeError> {
        Ok(message.0.take())
    }
}

impl Decode<Bytes> for Raw {
    fn decode(&self, body: Bytes) -> Result<Bytes, DecodeError> {
        Ok(body)
    }
}
