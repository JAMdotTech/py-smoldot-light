# JAM binding test fixtures

## Graypaper 0.8.1

`gp081-dev-spec.json.gz` contains the unmodified `pyjamaz/data/chainspecs/dev-spec.json`
from [PyJAMaz 0.4.0](https://github.com/JAMdotTech/pyjamaz-poc/blob/9e05269fea8a80e8238b64487a5f74490b858713/pyjamaz/data/chainspecs/dev-spec.json)
at `9e05269fea8a80e8238b64487a5f74490b858713` (Apache-2.0). The spec is a Tiny
genesis with two cores and six validators, built with the Bootstrap guest from
the [CC0 conformance vectors](https://github.com/jam-conformance/jam-test-vectors/pull/117)
at `af667627ba4bb26baf214d1ac049ba4d202ba2c8`. The tests add a loopback bootnode
in memory to exercise initialization independently of live network peers.

The uncompressed SHA-256 is `70c62c9a9ab40977ad08a47a1da79341b3fb735e3ec5772f8c2915053ace276e`.
The genesis hash is `ad0137b66da6dd0b13f7a1468fc28dfc4bba96eca9c8aa468752f81f325cb6ce`.
PyJAMaz's `PatriciaMerkleTrie` computes the genesis posterior state root
`95fafd3f643868856b70a3c5c3c7a77a0e10263e2782bfb429461dd575d01ae2`.

## Historical Graypaper 0.8.0 capture

`jam-chain-spec.json` is copied unchanged from
`lib/src/jam/fixtures/polkajam/chain-spec.polkajam.json` in
[`paritytech/smoldot`](https://github.com/paritytech/smoldot/blob/fb3eb3bc7c30212cb1ce782d4281032d9a738785/lib/src/jam/fixtures/polkajam/chain-spec.polkajam.json)
at `fb3eb3bc7c30212cb1ce782d4281032d9a738785`.

It contains public protocol data captured from PolkaJAM 0.1.29 / GP 0.8.0.
The upstream capture README records the node revision
`8ceedf46c4828137c8835e4227d7f3a62ada0463`, capture date 2026-09-22, and a
six-validator Tiny network with empty guest binaries. It is test input only.

The tests add an unreachable loopback bootnode with the public deterministic
P-256 identity from `light-base/src/jam_webtransport_cert/tests.rs` at the same
revision. This permits local initialization without depending on a live chain.
The smoldot repository license is preserved in `licenses/smoldot/LICENSE`.

Fixture SHA256: `3a17a796236f45d10a3c0fc791f57260b61117cadd8a4cb567f9d410a272d33c`.
