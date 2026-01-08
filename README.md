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
from py_smoldot_light import SmoldotClient

client = SmoldotClient()

# Load a chain spec JSON string (Polkadot, Kusama, or a local chain).
with open("polkadot.json", "r", encoding="utf-8") as f:
    chain_spec = f.read()

chain_id = client.add_chain(chain_spec)

# Send a JSON-RPC request.
client.json_rpc_request(chain_id, '{"id":1,"jsonrpc":"2.0","method":"system_name","params":[]}')

# Drain any available responses (non-blocking).
responses = client.drain_responses(chain_id, max=10)
for msg in responses:
    print(msg)
```

## Getting a Polkadot Chain Spec
You can fetch a live Polkadot chain spec JSON from a running node:

```python
from substrateinterface import SubstrateInterface

substrate = SubstrateInterface(
    url="ws://127.0.0.1:9944"
)

response = substrate.rpc_request(method="sync_state_genSyncSpec", params=[False])
```
or
```bash
curl -H "Content-Type: application/json" \
  -d '{"id":1,"jsonrpc":"2.0","method":"sync_state_genSyncSpec","params":[]}' \
  http://127.0.0.1:9933 > polkadot.json
```

## Notes
- JSON-RPC requests are queued; responses are drained via `drain_responses`.
- Chain specs are standard Substrate JSON spec files.
