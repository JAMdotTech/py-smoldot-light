# Third-party source notices

The JAM extension uses the reviewed [`arjanz/smoldot`](https://github.com/arjanz/smoldot)
fork at commit `8f7cc709f7278770449500a62379cb9edd988991`, based on Parity's
JAM prototype at `fb3eb3bc7c30212cb1ce782d4281032d9a738785`.
The existing Substrate extension continues to use smoldot-light 0.19.

Smoldot sources carry `GPL-3.0-or-later WITH Classpath-exception-2.0` notices.
Their license and exception text are distributed in `licenses/smoldot/LICENSE`.
The Rust/Python bridge source in this repository retains its existing license.
Dependency versions and integrity information are recorded in Cargo.lock.
