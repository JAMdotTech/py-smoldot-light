# JAM binding test fixture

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
