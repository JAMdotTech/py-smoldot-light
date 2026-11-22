# py-smoldot-light

Python bindings for the `smoldot_light` Rust crate using PyO3. The goal is to run a lightweight
Polkadot client in Python and connect it to `py-polkadot-sdk`.

## Overview
- Rust core: `smoldot_light` provides the light client implementation.
- Python API: `SmoldotClient` exposes JSON-RPC request/response plumbing.
- Build system: `maturin` builds and installs the extension module.

## Quick Start
Build and install into your active virtualenv:

```bash
maturin develop
```

## Example Usage (Python)
```python
from smoldot_light import SmoldotClient

client = SmoldotClient()

# Load a chain spec JSON string (Polkadot, Kusama, or a local chain).
with open("polkadot.json", "r", encoding="utf-8") as f:
    chain_spec = f.read()

relay_chain_id = client.add_chain(chain_spec)

# If you are connecting a parachain, pass the relay chain id(s).
# asset_hub_id = client.add_chain(asset_hub_spec, relay_chain_ids=[relay_chain_id])

# Send a JSON-RPC request.
client.json_rpc_request(relay_chain_id, '{"id":1,"jsonrpc":"2.0","method":"system_name","params":[]}')

# Drain any available responses (non-blocking).
responses = client.drain_responses(relay_chain_id, max=10)
for msg in responses:
    print(msg)
```

## Getting a Substrate Chain Spec
You can fetch a live Substrate chain spec JSON from a running node:

```python
from substrateinterface import SubstrateInterface

substrate = SubstrateInterface(
    url="ws://127.0.0.1:9944"
)

response = substrate.rpc_request(method="sync_state_genSyncSpec", params=[False])
```

## Notes
- JSON-RPC requests are queued; responses are drained via `drain_responses`.
- Chain specs are standard Substrate JSON spec files.


## Embedded JAM engine (GP 0.8.0)

The optional Rust `jam` feature adds `JamSmoldotClient`; maturin wheel builds
include it. `SmoldotClient` and its existing Substrate dependencies/API are
retained separately. The JAM engine uses the pinned `arjanz/smoldot` fork of
Parity's prototype; it does not run a browser, Node.js, or a node RPC gateway.
Prefer the asynchronous `jamsdk[light]` facade for application code.

`JamSmoldotClient(response_callback, max_pending_requests=64, queue_size=256,
max_size=33554432)` owns one active JAM chain. Add it with
`add_chain(spec_json, genesis_hash, allow_provisional=False)`, where
`genesis_hash` is exactly 32 trusted bytes. The specification is checked against
that hash before the chain is started. The binding always disables the
prototype's authority-only warp path. Provisional state reads require the
explicit opt-in; they must not be presented as finalized.

The low-level methods are `json_rpc_request(chain_id, request_json)`,
`cancel_request(chain_id, request_id)`, `remove_chain(chain_id)`, and `close()`.
Requests have bounded ownership and size limits. Cancellation releases active
ownership and requests native cancellation; an ID stays reserved until the
native operation ends, so late results cannot be confused with a newer request.
Callbacks receive JSON text on the native owner thread, without a duplicated
response buffer. They should wake an event loop or enqueue bounded work and
return promptly. An unexpected native failure emits `jam_clientStopped`.

Always call `close()` (the SDK context manager does this). It cancels owned
chains and joins the native owner/platform workers while releasing the GIL.
`closed`, `error`, and `pending_requests` expose lifecycle status. Use separate
instances for independent chains; numeric external chain IDs are never reused
within one instance.

Offline checks, after installing a wheel into the active environment:

```sh
cargo +1.99.1 test --locked --features jam
python -m unittest discover -s tests -p test_jam_bindings.py
```

The live Polkadot Rust smoke test remains opt-in/ignored. Source and license
notices are in `THIRD_PARTY_NOTICES.md`; the public JAM fixture provenance is in
`tests/fixtures/SOURCE.md`.
