# Third-Party Notices

This project (`dreads`) is an independent, from-scratch implementation. It is
not a fork of Redis or Valkey and shares no source code with them. What it reproduces
of Valkey (texts of errors, a file format, scenarios of tests) is named below, and so
are the libraries that it is linked with and the test suites of others that it is run
against.

## Lua — vendored interpreter (MIT)

`dreads` builds against a locally-patched **Lua 5.4.8** linked statically instead of
the system `liblua5.4`. The repo does NOT vendor Lua's source; `vendor/lua/build.sh`
downloads the pristine upstream tarball (sha256-verified) and applies dreads' own
patch (`vendor/lua/dreads-readonly-5.4.8.patch`) at build time. The patch adds
VM-level read-only tables (a `readonly` flag on `Table` honored by every set path) —
the mechanism that makes the script sandbox tamper-proof. Lua is Copyright © 1994–2025
Lua.org, PUC-Rio, distributed under the MIT license. The patch is dreads' own; the
idea is common to Redis/Valkey (which patch their vendored Lua 5.1 similarly), but no
Redis/Valkey Lua source was copied — our patch is derived for Lua 5.4.

## Valkey — error message strings

For wire-protocol compatibility, `dreads` reproduces a number of client-facing
**error message strings** (e.g. `ERR value is not an integer or out of range`,
`WRONGTYPE Operation against a key holding the wrong kind of value`) verbatim
from Valkey so that existing Redis/Valkey clients and tests observe identical
error text.

## Valkey — RDB / listpack wire format

`dreads` also reproduces the **RDB serialization byte format** (DUMP/RESTORE),
including the listpack and stream-listpack layouts, the length/type encodings,
the CRC64-Jones footer, and protocol constants (RDB_VERSION, type bytes), so that
DUMP payloads interoperate byte-for-byte with Redis/Valkey. This is an external
wire specification (like a protocol RFC) reproduced for compatibility — dreads'
own data structures and architecture are unrelated to Valkey's.

## Valkey — test scenarios (ported)

`dreads`' test suite (`source/tests/valkey_*_tests.d`) ports the SCENARIOS and
expected behaviours of Valkey's unit tests (`tests/unit/**/*.tcl`) — the same
inputs and asserted outputs — re-expressed as native D `unittest`s driving dreads'
own command dispatch. These validate client-visible behaviour parity; no Valkey
source code, structure, or logic was copied into dreads' architecture.

These strings, format constants, and test scenarios are the only material derived
from Valkey; no Valkey source code, structure, or logic was copied into dreads'
architecture.

Valkey is distributed under the BSD 3-Clause License, which permits this use
provided the following copyright notice, conditions, and disclaimer are
retained:

```
BSD 3-Clause License

Copyright (c) 2024-present, Valkey contributors
Copyright (c) 2006-2020, Redis Ltd.
All rights reserved.

Redistribution and use in source and binary forms, with or without
modification, are permitted provided that the following conditions are met:

1. Redistributions of source code must retain the above copyright notice,
   this list of conditions and the following disclaimer.

2. Redistributions in binary form must reproduce the above copyright notice,
   this list of conditions and the following disclaimer in the documentation
   and/or other materials provided with the distribution.

3. Neither the name of the copyright holder nor the names of its
   contributors may be used to endorse or promote products derived from
   this software without specific prior written permission.

THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS"
AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE
IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE
DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT HOLDER OR CONTRIBUTORS BE LIABLE
FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL
DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR
SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER
CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY,
OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE
OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
```

Upstream: https://github.com/valkey-io/valkey (BSD 3-Clause).

## Libraries in the program

None has its source in this repository: dub, the system or the `build.sh` in `vendor/` gets them, and they are
used as they are (Lua apart, above). `draft` (`vendor/raft`) and `emplace` (`vendor/emplace`) are our own, MIT.

| library | licence |
|---|---|
| vibe-core, eventcore, vibe-container | MIT |
| automem | BSD 3-Clause |
| stdx-allocator, taggedalgebraic, during | Boost 1.0 |
| libsodium, and libsodiumd (its D binding) | ISC |
| OpenSSL 3 and later | Apache 2.0 |
| jemalloc | BSD 2-Clause |
| LZ4 (the library) | BSD 2-Clause |
| Zstandard | BSD 3-Clause (or GPLv2: we take the first) |
| Snappy | BSD 3-Clause |
| zlib | zlib |
| the runtime and the standard library of D | Boost 1.0 |
| in the page of the dashboard: preact, uPlot, Prism, CodeJar | MIT |

For the unit tests only: unit-threaded (BSD 3-Clause), fluent-asserts (MIT), test_allocator (BSD).

## Test suites of others

These are not part of dreads, and are in no program or image of ours: they are run against it from outside.

- `conformance/rmq-erlang-ct/test/dreads_system_SUITE.erl` is `system_SUITE.erl` of RabbitMQ's Erlang client,
  Copyright (c) 2007-2025 Broadcom, adapted. **Mozilla Public License 2.0**: that file stays under it, whatever the
  licence of the rest; its text is at https://mozilla.org/MPL/2.0/.
- `conformance/rmq-java/` has a list of tests and a patch for the RabbitMQ Java client, Copyright (c) 2007-2026
  Broadcom, under MPL 2.0, GPLv2 or **Apache 2.0**, of which we take the last.
- The rest (Valkey's own runner, pika, Paho, librdkafka, qpid-proton, rhea, franz-go) is fetched where it is run.
  No code of theirs is here: only how to run them, and their results.
