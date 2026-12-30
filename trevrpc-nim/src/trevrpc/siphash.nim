## SipHash-2-4, for tables whose keys clients choose. Those of Nim hash without a secret, so that
## somebody can choose keys that all land in one place, where finding one takes a search through all.

import std/bitops

{.push raises: [], gcsafe.}

type SipKey* = array[2, uint64] ## The secret.

func sipHash*(secret: SipKey, data: string): uint64 =
  var
    v0 = secret[0] xor 0x736f6d6570736575'u64
    v1 = secret[1] xor 0x646f72616e646f6d'u64
    v2 = secret[0] xor 0x6c7967656e657261'u64
    v3 = secret[1] xor 0x7465646279746573'u64

  template mix(rounds: int) =
    for _ in 1 .. rounds:
      v0 += v1
      v1 = rotateLeftBits(v1, 13) xor v0
      v0 = rotateLeftBits(v0, 32)
      v2 += v3
      v3 = rotateLeftBits(v3, 16) xor v2
      v0 += v3
      v3 = rotateLeftBits(v3, 21) xor v0
      v2 += v1
      v1 = rotateLeftBits(v1, 17) xor v2
      v2 = rotateLeftBits(v2, 32)

  template take(word: uint64) =
    v3 = v3 xor word
    mix(2)
    v0 = v0 xor word

  # Little-endian words, the last of which ends in the length.
  var word = 0'u64
  for index, character in data:
    word = word or uint64(ord(character)) shl (8 * (index mod 8))
    if index mod 8 == 7:
      take(word)
      word = 0
  take(word or uint64(data.len) shl 56)
  v2 = v2 xor 0xff
  mix(4)
  v0 xor v1 xor v2 xor v3
