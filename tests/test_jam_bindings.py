"""Offline native binding ownership and protocol-boundary checks."""

import base64
import hashlib
import json
from pathlib import Path
import threading
import unittest

from smoldot_light import JamSmoldotClient, SmoldotClient


SPEC = Path(__file__).parent / "fixtures/jam-chain-spec.json"


def specification():
    value = json.loads(SPEC.read_text())
    # This valid, public P-256 identity is a deterministic upstream TLS vector.
    # Port 9 has no node; these checks need no live chain or external peer.
    value["bootnodes_p256"] = [
        "vpd4xdkksbst3rws2vjgmol2bkibjlnenafxetaoak5k44kqskwfa@127.0.0.1:9"
    ]
    header = bytes.fromhex(value["genesis_header"].removeprefix("0x"))
    return json.dumps(value), hashlib.blake2b(header, digest_size=32).digest()


class JamBindingTests(unittest.TestCase):
    def test_old_substrate_entrypoint_is_preserved(self):
        self.assertTrue(callable(SmoldotClient))
        for method in ("add_chain", "json_rpc_request", "drain_responses"):
            self.assertTrue(hasattr(SmoldotClient, method))
        legacy = SmoldotClient(user_agent_name="jamsdk-regression", user_agent_version="0.2.0a1")
        with self.assertRaises(KeyError):
            legacy.drain_responses(0, max=1)

    def test_limits_and_callback_are_validated_before_startup(self):
        with self.assertRaises(TypeError):
            JamSmoldotClient(None)
        for option in ("max_pending_requests", "queue_size", "max_size"):
            with self.subTest(option=option):
                with self.assertRaises(ValueError):
                    JamSmoldotClient(lambda _: None, **{option: 0})

    def test_mismatched_genesis_cannot_add_a_chain(self):
        spec, expected = specification()
        client = JamSmoldotClient(lambda _: None)
        try:
            with self.assertRaisesRegex(ValueError, "expected genesis"):
                client.add_chain(spec, bytes([expected[0] ^ 1]) + expected[1:])
            with self.assertRaisesRegex(ValueError, "32 bytes"):
                client.add_chain(spec, b"short")
            with self.assertRaisesRegex(ValueError, "invalid JAM"):
                client.add_chain("{}", expected)
            partial = json.loads(spec)
            chapter_one = next(key for key in partial["genesis_state"]
                if bytes.fromhex(key.removeprefix("0x")) == b"\x01" + bytes(30))
            del partial["genesis_state"][chapter_one]
            with self.assertRaisesRegex(RuntimeError, "MissingTrustedStateRoot"):
                client.add_chain(json.dumps(partial), expected)
        finally:
            client.close()
        self.assertTrue(client.closed)
        self.assertIsNone(client.error)

    def test_owned_chain_can_respond_remove_and_close(self):
        spec, expected = specification()
        received = []
        ready = threading.Event()

        def callback(message):
            received.append(json.loads(message))
            ready.set()

        client = JamSmoldotClient(callback)
        try:
            chain = client.add_chain(spec, expected)
            with self.assertRaisesRegex(RuntimeError, "one JAM chain"):
                client.add_chain(spec, expected)
            with self.assertRaisesRegex(ValueError, "provisional"):
                client.json_rpc_request(chain, json.dumps({"jsonrpc": "2.0", "id": 1,
                    "method": "jam_verificationContext", "params": ["AA==", True]}))
            client.json_rpc_request(chain, json.dumps({"jsonrpc": "2.0", "id": 0,
                "method": "rpc_methods", "params": []}))
            self.assertTrue(ready.wait(10), "native RPC did not answer")
            self.assertEqual(received[0]["id"], 0)
            self.assertIn("result", received[0])
            self.assertEqual(client.pending_requests, 0)
            ready.clear()
            received.clear()
            client.json_rpc_request(chain, json.dumps({"jsonrpc": "2.0", "id": 1,
                "method": "jam_parameters", "params": []}))
            self.assertTrue(ready.wait(5), "native parameter query deadlocked")
            self.assertEqual(received[0]["id"], 1)
            self.assertEqual(received[0]["result"]["V1"]["core_count"], 2)
            client.remove_chain(chain)
            with self.assertRaises(KeyError):
                client.json_rpc_request(chain, '{"jsonrpc":"2.0","id":2,"method":"rpc_methods"}')
            with self.assertRaises(KeyError):
                client.remove_chain(chain)
            replacement = client.add_chain(spec, expected)
            self.assertGreater(replacement, chain)
        finally:
            client.close()
        client.close()
        self.assertTrue(client.closed)
        with self.assertRaisesRegex(RuntimeError, "closed"):
            client.add_chain(spec, expected)

    def test_cancel_releases_the_native_proof_request(self):
        spec, expected = specification()
        received = []
        ready = threading.Event()

        def callback(message):
            received.append(json.loads(message))
            ready.set()

        client = JamSmoldotClient(callback)
        try:
            chain = client.add_chain(spec, expected)
            block = base64.b64encode(expected).decode()
            client.json_rpc_request(chain, json.dumps({"jsonrpc": "2.0", "id": 0,
                "method": "jam_verificationContext", "params": [block, False]}))
            self.assertTrue(ready.wait(5))
            context = received[0]["result"]
            ready.clear()
            received.clear()
            client.json_rpc_request(chain, json.dumps({"jsonrpc": "2.0", "id": 1,
                "method": "jam_stateValue", "params": [block, context["state_root"],
                    base64.b64encode(b"k" * 31).decode(), False]}))
            client.cancel_request(chain, 1)
            self.assertTrue(ready.wait(5), "native cancellation did not acknowledge termination")
            self.assertEqual(received[0]["id"], 1)
            self.assertEqual(received[0]["error"]["code"], -32800)
            self.assertEqual(client.pending_requests, 0)
        finally:
            client.close()

    def test_callback_failure_stops_the_owned_runtime(self):
        spec, expected = specification()
        reached = threading.Event()

        def callback(_):
            reached.set()
            raise RuntimeError("consumer failed")

        client = JamSmoldotClient(callback)
        chain = client.add_chain(spec, expected)
        client.json_rpc_request(chain, '{"jsonrpc":"2.0","id":0,"method":"rpc_methods"}')
        self.assertTrue(reached.wait(10))
        with self.assertRaisesRegex(RuntimeError, "callback failed"):
            client.close()
        self.assertTrue(client.closed)


if __name__ == "__main__":
    unittest.main()
