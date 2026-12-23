//! What the control messages, the protobuf messages of the protocol itself, are checked for beyond
//! what prost checks.
//!
//! prost keeps the low 32 bits of a varint that is too large for a `uint32` or enum field, as
//! protobuf specifies, so a STATUS with the code 2^32 would read as `OK`. In a control message such
//! a field makes the payload malformed.

use std::fmt;

/// A protobuf message of the protocol itself: the payload of a REQUEST, HEADERS, ANSWER, STATUS or
/// `PRIORITY_UPDATE` frame. Only this crate's messages are.
pub trait ControlMessage: prost::Message + Default + Fields {}

/// The fields of a control message, or of a message nested in one, that hold 32-bit integers.
pub trait Fields {
    /// What the field `number` holds.
    fn field(_number: u64) -> Field {
        Field::Other
    }
}

/// What a field holds, as far as its range matters.
#[derive(Clone, Copy)]
pub enum Field {
    /// A `uint32`, or a repeated one, packed or not.
    Uint32,
    /// An enum, which is an `int32` on the wire: a negative one is extended to 64 bits.
    Enum,
    /// A message with the given fields.
    Message(fn(u64) -> Field),
    /// Anything that is not checked, including fields this version does not know.
    Other,
}

impl Field {
    fn check(self, value: u64) -> Option<()> {
        let fits = match self {
            Self::Uint32 => u32::try_from(value).is_ok(),
            Self::Enum => i32::try_from(value.cast_signed()).is_ok(),
            Self::Message(_) | Self::Other => true,
        };
        fits.then_some(())
    }
}

/// A control message holds an integer that does not fit its field.
#[derive(Debug)]
pub struct IntegerOutOfRange;

impl fmt::Display for IntegerOutOfRange {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a 32-bit integer field holds a larger value")
    }
}

impl std::error::Error for IntegerOutOfRange {}

/// Checks that the integers in `payload`, which prost decoded as an `M`, fit their fields.
pub fn check_integers<M: ControlMessage>(payload: &[u8]) -> Result<(), IntegerOutOfRange> {
    check_message(payload, M::field).ok_or(IntegerOutOfRange)
}

/// `None` if an integer does not fit its field. So is anything prost would have refused.
fn check_message(mut payload: &[u8], field: fn(u64) -> Field) -> Option<()> {
    // How many groups are open. No message has a group field, so none of what they hold is known.
    let mut groups = 0_usize;
    while !payload.is_empty() {
        let key = take_varint(&mut payload)?;
        let kind = if groups == 0 {
            field(key >> 3)
        } else {
            Field::Other
        };
        match key & 7 {
            0 => kind.check(take_varint(&mut payload)?)?,
            1 => payload = payload.get(8..)?,
            2 => {
                let len = usize::try_from(take_varint(&mut payload)?).ok()?;
                let (mut value, rest) = payload.split_at_checked(len)?;
                payload = rest;
                match kind {
                    Field::Message(nested) => check_message(value, nested)?,
                    Field::Uint32 | Field::Enum => {
                        while !value.is_empty() {
                            kind.check(take_varint(&mut value)?)?;
                        }
                    }
                    Field::Other => {}
                }
            }
            3 => groups = groups.checked_add(1)?,
            4 => groups = groups.checked_sub(1)?,
            5 => payload = payload.get(4..)?,
            _ => return None,
        }
    }
    Some(())
}

/// Takes a protobuf varint of at most ten bytes off the front of `payload`.
fn take_varint(payload: &mut &[u8]) -> Option<u64> {
    let mut value = 0;
    for shift in (0..u64::BITS).step_by(7) {
        let (&byte, rest) = payload.split_first()?;
        *payload = rest;
        value |= u64::from(byte & 0x7f) << shift;
        if byte < 0x80 {
            return Some(value);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use crate::framing::decode_payload;
    use crate::{Code, RpcAnswer, RpcRequest, RpcStatus};

    /// The varint field `number` with `value`.
    fn varint_field(number: u32, value: u64) -> Vec<u8> {
        let mut field = Vec::new();
        prost::encoding::uint64::encode(number, &value, &mut field);
        field
    }

    #[test]
    fn values_that_fit_their_fields_decode() {
        let status = decode_payload::<RpcStatus>(&varint_field(1, u64::from(u32::MAX)))
            .expect("the largest code should decode");
        assert_eq!(status.code, u32::MAX);

        for kind in [i32::MIN, -1, i32::MAX] {
            let request =
                decode_payload::<RpcRequest>(&varint_field(3, i64::from(kind).cast_unsigned()))
                    .expect("any int32 should decode");
            assert_eq!(request.kind, kind);
        }
    }

    #[test]
    fn values_past_their_fields_range_are_malformed() {
        let status = decode_payload::<RpcStatus>(&varint_field(1, 1 << 32))
            .expect_err("a code of 2^32 should not decode")
            .into_status();
        assert_eq!(status.code(), Code::InvalidArgument);

        for kind in [1 << 31, (1 << 32) - 1, 1 << 32, 1 << 63] {
            assert!(
                decode_payload::<RpcRequest>(&varint_field(3, kind)).is_err(),
                "kind {kind:#x}"
            );
        }
    }

    #[test]
    fn only_the_messages_own_fields_are_checked() {
        // Field 3 of an ANSWER is a uint32. An unknown group (15) with a string and a group in it
        // may hold a field 3 of any value, and a metadata value (field 1 of HEADERS) any bytes.
        let large = varint_field(3, 1 << 32);
        let mut group = vec![0x7b, 0x12, 0x01, 0x7c, 0x7b];
        group.extend(&large);
        group.push(0x7c);
        group.extend(&large);
        group.push(0x7c);
        let known = varint_field(3, 7);
        let answer = decode_payload::<RpcAnswer>(&[&group[..], &known].concat())
            .expect("an unknown group should be skipped");
        assert_eq!(answer.connection_metadata, 7);
        assert!(decode_payload::<RpcAnswer>(&[&group[..], &large].concat()).is_err());
    }
}
