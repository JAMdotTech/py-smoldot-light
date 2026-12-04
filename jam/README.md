# smoldot-jam

`smoldot-jam` embeds a GP 0.8.1 JAM light client in Python. It connects to
pinned WebTransport peers and follows authenticated headers continuously from
a caller-trusted genesis or checkpoint. It can verify state reads against an
authenticated root and expose UP0 announcements and CE128 block history for
display. Those observations are labeled `peer_announced`.

```sh
python -m pip install smoldot-jam==0.1.0
```

Release wheels target CPython 3.12–3.14 on Linux x86-64 (manylinux), macOS
arm64, and Windows x64. Source builds use Rust 1.99.1 and the Git dependency
pinned in `Cargo.toml` and `Cargo.lock`.

```python
from smoldot_jam import JamSmoldotClient

assert JamSmoldotClient.PROTOCOL_VERSION == "0.8.1"
```

Construct `JamSmoldotClient(response_callback)` and use
`add_chain(spec_json, genesis_hash, allow_provisional=False)` with the trusted
32-byte genesis hash. The default state policy requires a trusted anchor or
GRANDPA-finalized root. `allow_provisional=True` also permits state proofs
against posterior roots committed by an authenticated child header.

Send in-process JSON-RPC requests with `json_rpc_request(chain_id, request_json)`.
The callback receives JSON text on the native owner thread. Keep it short and
transfer results to your application through a bounded queue or event-loop
wakeup. `cancel_request(chain_id, id)` releases the caller's ownership and
forwards cancellation to the engine. A request ID stays reserved until its
terminal response arrives. Always call `close()` to join the native worker.
See the [native API and trust model](https://github.com/arjanz/smoldot/blob/1771e330c9ec4c39f880ac95f02c9474e778e31a/docs/jamsdk-native.md).

## Build and release

From the `jam` directory, use an active Python environment with maturin and
pytest installed.

```sh
cargo +1.99.1 test --locked
RUSTUP_TOOLCHAIN=1.99.1 maturin build --release --locked --compatibility pypi --out dist
python -m pip install --force-reinstall --no-deps --no-index --find-links dist smoldot-jam
python -m pytest -q
```

The JAM release workflow builds and tests wheels on branch pushes and manual
runs. Publishing requires a `jam-v<version>` tag matching the version in
`Cargo.toml`.
The pending PyPI Trusted Publisher for `smoldot-jam` uses owner `JAMdotTech`,
repository `py-smoldot-light`, workflow `jam-release.yml`, and environment
`pypi-jam`.
