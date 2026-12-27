//! A codec for messages that Python encodes and decodes.

use std::cell::Cell;

use bytes::Bytes;
use trevrpc::codec::{Decode, DecodeError, Encode, EncodeError};

/// Passes encoded messages through.
#[derive(Clone, Copy)]
pub struct Raw;

/// An encoded request message, which encoding takes out of it instead of copying it.
pub struct Outgoing(Cell<Vec<u8>>);

impl Outgoing {
    pub fn new(body: &[u8]) -> Self {
        Self(Cell::new(body.to_vec()))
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
