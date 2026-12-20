"""Unit tests for the records and structured payloads. Run with
`python3 -I -m unittest discover -s bench`."""

import dataclasses
import hashlib
import json
import unittest

import payload


class RecordsTest(unittest.TestCase):
    def test_matches_the_golden_digest(self) -> None:
        generator = payload.Records(payload.WORKER_SEED)
        digest = hashlib.sha256()
        for size in payload.TRAINING_SIZES:
            digest.update(generator.message(size))

        self.assertEqual(payload.GOLDEN_SHA256, digest.hexdigest())

    def test_messages_are_records_cut_to_size(self) -> None:
        generator = payload.Records(payload.WORKER_SEED)
        message = generator.message(1024)

        self.assertEqual(1024, len(message))
        first = json.loads(message.split(b"\n")[0])
        self.assertEqual(
            ["ts", "service", "region", "method", "route", "status", "latency_ms", "trace", "user"],
            list(first),
        )
        # The next message starts with a new record, and differs.
        following = generator.message(1024)
        self.assertTrue(following.startswith(b'{"ts":'))
        self.assertNotEqual(message, following)

    def test_structured_matches_the_golden_digest(self) -> None:
        generator = payload.Records(payload.WORKER_SEED)
        digest = hashlib.sha256()
        for size in payload.TRAINING_SIZES:
            for record in generator.structured(size):
                digest.update(record.line().encode("ascii"))
            digest.update(b"\n")

        self.assertEqual(payload.STRUCTURED_GOLDEN_SHA256, digest.hexdigest())

    def test_structured_messages_hold_the_records_that_fit(self) -> None:
        generator = payload.Records(payload.WORKER_SEED)
        message = generator.structured(1024)

        lines = sum(len(record.line()) for record in message)
        self.assertLessEqual(lines, 1024)
        # The next record would not have fit; the generator discarded it.
        self.assertEqual(len(message) + 1, generator.count)
        # A size below one record still holds one.
        self.assertEqual(1, len(generator.structured(1)))

    def test_structured_records_are_the_records_lines(self) -> None:
        text = payload.Records(payload.WORKER_SEED).message(4096)
        records = payload.Records(payload.WORKER_SEED).structured(4096)

        self.assertTrue(text.startswith("".join(r.line() for r in records).encode("ascii")))
        self.assertEqual(json.loads(records[0].line()), dataclasses.asdict(records[0]))

    def test_structured_messages_encode_as_the_clients_do(self) -> None:
        # The clients' payload_bytes: the mean encoded size of the first 100 messages.
        for size, mean in ((64, 96.93), (1024, 483.07)):
            generator = payload.Records(payload.WORKER_SEED)
            total = sum(
                len(payload.encode_structured(generator.structured(size))) for _ in range(100)
            )
            self.assertAlmostEqual(mean, total / 100)
        # EchoRequest.records (field 11, length-delimited), then LogRecord's ts (field 1, varint).
        record = payload.Records(payload.WORKER_SEED).structured(64)
        self.assertEqual(bytes((0x5A,)), payload.encode_structured(record)[:1])
        self.assertEqual(bytes((0x08,)), payload.encode_structured(record)[2:3])

    def test_structured_training_samples_are_encoded_messages(self) -> None:
        samples = payload.training_samples("structured")

        self.assertEqual(payload.TRAINING_MESSAGES, len(samples))
        generator = payload.Records(payload.TRAINING_SEED)
        self.assertEqual(payload.encode_structured(generator.structured(64)), samples[0])

    def test_training_samples_cycle_through_the_sizes(self) -> None:
        samples = payload.training_samples()

        self.assertEqual(payload.TRAINING_MESSAGES, len(samples))
        self.assertEqual([64, 256, 1024, 4096, 64], [len(sample) for sample in samples[:5]])


if __name__ == "__main__":
    _ = unittest.main()
