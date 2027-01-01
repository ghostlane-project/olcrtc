# Versions

[RU](versioning.ru.md) / **EN**

The engine's versions are git tags of the form `vMAJOR.MINOR.PATCH` on commits
of the `proofkit` branch. Every tag has a
[GitHub release](https://github.com/ghostlane-project/olcrtc/releases) that says
what changed since the previous one and where that engine ships.

## The rules

- **MINOR** grows for a new carrier, new behaviour, or anything a peer sees on
  the wire: the handshake, the frames, a server's YAML. **PATCH** grows for a
  change that touches none of that: a fix inside one side, the gate, tests,
  docs. MAJOR stays 0 while the Go API may still change.
- **A tag never moves and is never deleted.** The Go checksum database keeps
  the commit behind every version a proxy has served, so a tag that moved would
  fail every later build that already knew it. A mistake is fixed by the next
  version.
- **Every engine that ships gets its tag first**, a client's pin and a server
  build alike. The release names what ships it.
- **Consumers name the version.** The module keeps its upstream path, so a Go
  consumer writes `require github.com/openlibrecommunity/olcrtc vX.Y.Z` and
  `replace github.com/openlibrecommunity/olcrtc => github.com/ghostlane-project/olcrtc vX.Y.Z`.
- **A binary says its version.** `olcrtc -version` prints it, and the first line
  of every run logs it. A build from a clean checkout of a tag says the tag
  (`v0.12.0`). Any other build says a pseudo-version past the last tag, which
  names its commit and ends in `+dirty` when the tree had changes.

## Releasing a version

1. The change is merged into `proofkit`, and CI, the gate included, is green on
   the commit.
2. Tag it and push the tag:

   ```sh
   git tag -a vX.Y.Z <commit> -m "olcRTC vX.Y.Z"
   git push origin vX.Y.Z
   ```

3. Publish a release for the tag: what changed since the previous tag, by its
   merges, and where it ships. Add its line to the table below.

## Versions

The [releases page](https://github.com/ghostlane-project/olcrtc/releases) is the
full list.

| Version | Commit | Date | Ships in |
|---|---|---|---|
| v0.23.0 | `cf51dfab` | 2026-12-31 | a server build, `v0.23.0` (Yandex Telemost carries a tunnel again over `vp8channel`: a frame says that it is a keyframe only when one is due; the install script's default build, #113) |
| v0.22.1 | `381cd516` | 2026-12-30 | a server build, `v0.22.1` (the place of a VK Teams or VK Calls guest who leaves is given back, so a server hears whoever comes after; the install script's default build, #111) |
| v0.22.0 | `9189bbb0` | 2026-12-30 | a server build, `v0.22.0` (every session runs under keys of its own, made from the room key and a key share of each end; a server given `crypto.identity_file` proves itself to a client that knows its public key, `crypto.server_key` or `%server-key=` in a link; a Bitrix24 conference page that breaks off is asked again, and a client may keep its guest between starts; the install script's default build, #107 to #109) |
| v0.21.0 | `d7931630` | 2026-12-27 | a server build, `v0.21.0` (`vp8channel` at twice the rate: sixty frames a second by default, every packet of a frame read by itself, a send window that follows the line in front of the peer; `net.ice_udp_ports` for a host whose firewall lets in one range of ports; a dion end put out of the call while its media comes up rejoins; the install script's default build, #98 to #101) |
| v0.20.0 | `04e465c9` | 2026-12-24 | a server build, `v0.20.0` (a new carrier: Bitrix24, `bitrix24` over `datachannel`: the server hosts a conference with a token pair it is handed, clients join it as guests; the install script's default build, #96) |
| v0.19.0 | `ff6a3511` | 2026-12-20 | the install script's default build (`install.sh` downloads no helper binary and writes the config 0600; the signalling WebSockets of dion, maxcalls and vkcalls have an 8 MiB read limit; the egress policy also refuses the host's own interface addresses, #94) |
| v0.18.0 | `8e99b6fc` | 2026-12-18 | a server build, `v0.18.0` (a new carrier: VK Teams, `vkteams` over `vp8channel`, also accepted as `myteam`; both ends join as guests with the call's join link, #90, #91) |
| v0.17.0 | `00189eff` | 2026-12-03 | a server build, `v0.17.0` (a new carrier: Kontur Talk, `ktalk` over `datachannel` on the Jitsi engine, both ends guests; the Jitsi relay window sized per leg; numbered Talk frames, #88) |
| v0.16.0 | `ae745514` | 2026-12-02 | a server build, `v0.16.0` (a new carrier: DION, `dion` over `vp8channel`; the server and the client join a room as guests, #83, #84) |
| v0.15.1 | `42dd44d2` | 2026-11-19 | a server build, `v0.15.1` (VK Calls: a signaling socket silent for 30 s is ended and the call rejoined, #80); the Rust client carries the same fix |
| v0.15.0 | `2d4266af` | 2026-11-09 | a server build, `v0.15.0` (`net.ice_local_ip`: the address ICE gathers on: host candidates and the bases of the UDP reflexive and relay ones; TCP and TLS TURN are dialed by the routing table; the key bounds the number of TURN allocations) |
| v0.14.0 | `0955ba7f` | 2026-11-04 | a server build, `v0.14.0` |
| v0.13.0 | `5b1e6172` | 2026-10-29 | a server build, `v0.13.0` |
| v0.12.1 | `d15b37ec` | 2026-10-23 | a server build, `metering-v12` |
| v0.12.0 | `b6cb4c41` | 2026-10-19 | Ghostlane 1.0.467 |
| v0.11.1 | `bac09891` | 2026-10-12 | Ghostlane 1.0.466 |
| v0.11.0 | `443c1854` | 2026-10-11 | a server build, `metering-v11` |

Engines before v0.11.0 were never tagged. v0.11.0 takes its minor number from
the server build it is, so that the eleventh server build and v0.11 name the
same engine. v0.11.1 is v0.11.0 with changes to the gate and the tests only.

## Release notes that need an action

- **v0.24.0**: none is required. `GET /stats` counts the bytes of a stream
  while it is open; earlier versions counted them when it closed, and not at
  all when the server stopped first. The answer has two new fields, `epoch` and
  `active_sessions`: a collector that refuses fields it does not know has to
  allow them. Nothing changes on the wire, and clients need nothing.
- **v0.23.0**: upgrade both ends of a Telemost room. Each marks the frames it
  sends, so one new end repairs one direction, and an old end still sends the
  way that Telemost's relay hardly forwards. No config changes. The other
  carriers need nothing.
- **v0.22.1**: upgrade a VK Teams or VK Calls server. On every earlier version
  one that stays in the same call hears its first 36 guests and nobody who
  comes after them, though `/stats` reads `up`; a restart helped until the
  next 36. Clients need nothing.
- **v0.22.0**: none is required; old and new ends work together, and two
  current ends give each session keys of its own. To use a server identity,
  upgrade the server's binary first, then add `crypto.identity_file` to its
  config (an older binary rejects the key), then hand clients the public half.
- **v0.21.0**: none is required; old and new ends work together. On a host
  whose firewall lets in one range of UDP ports, name it in
  `net.ice_udp_ports`: a DION call whose ports are refused goes through a
  relay. A config that sets `vp8.fps: 30` keeps thirty frames a second; take
  the line out for the new default of sixty.
- **v0.19.0**: a server whose `stats.listen` is not a loopback address (or is
  malformed) now stops at start with an error, where it used to log and keep
  running. Set `stats.allow_non_loopback: true` to keep a non-loopback address.
  `127.0.0.1:<port>` is unchanged. `install.sh` builds the tag it belongs to
  and stops instead of installing an older tag over a newer one.
