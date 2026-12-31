<div align="center">

<img src="https://github.com/openlibrecommunity/material/blob/master/olcrtc.png" width="250" height="250">

![License](https://img.shields.io/badge/license-WTFPL-0D1117?style=flat-square&logo=open-source-initiative&logoColor=green&labelColor=0D1117)
![Golang](https://img.shields.io/badge/-Golang-0D1117?style=flat-square&logo=go&logoColor=00A7D0)

[RU](providers.ru.md) / **EN**

</div>

# Carriers

A carrier is the service a tunnel meets in: a video-conference room that
forwards what its participants publish. This fork carries seven of them beyond
the upstream set - Telemost, WB Stream, SaluteJazz, VK Calls, MTS Link, DION, Kontur Talk and Bitrix24 -
and this page is about both halves of living with a carrier: pointing an
instance at a room you already have, and teaching the engine a service it
does not know yet.

## The three parts of a carrier

A carrier is not one component. Three of them meet, and the configuration
names each:

- **The auth provider** (`internal/auth/<name>`) turns what a user holds -
  a room link, an account token - into engine credentials
  (`engine.Credentials`: a join URL, a token, whatever the service needs in
  `Extra`). It reports the engine it feeds by name
  (`auth.Provider.Engine()`).
- **The engine** (`internal/engine/<name>`) joins the room and carries
  bytes: a reliable lane, maybe a lossy datagram lane, maybe addressing for
  individual peers. What an engine can do is what its capability interfaces
  say (`engine.PeerSession`, `engine.DatagramSession`, …), and a transport
  discovers them at runtime, not in the config.
- **The transport** (`internal/transport/<name>`) is how the tunnel itself
  rides the engine: `datachannel` over a provider's data channel,
  `vp8channel`/`videochannel` dressed as a published video track, or
  `seichannel`. The transport is a separate choice: whatever the engine
  supports, the yaml asks for by name.

| provider | engine | notes |
|---|---|---|
| `jitsi` | `jitsi` | upstream carrier; instance pools in [`jitsi.instances.yaml`](./jitsi.instances.yaml) |
| `telemost` | `goolom` | the relay drops most keyframes and holds a track for a moment after each, so `vp8channel` marks a frame as one only at the start and when the relay asks for it ([#112](https://github.com/ghostlane-project/olcrtc/issues/112)); both ends need an engine that does |
| `wbstream` | `livekit` | needs a WB account token |
| `salutejazz` | `salutejazz` | LiveKit-protocol SFU behind Sber's TURN; relay window per destination ([#49](https://github.com/ghostlane-project/olcrtc/issues/49)); Sber has refused to make an anonymous room since 2026-11-29 |
| `vkcalls` | `vkcalls` | VK Calls rooms; VK has refused every guest since 2026-12-02 (error 960, "Call requires auth") |
| `mtslink` | `mtslink` | MTS Link; the SFU forwards VP9/H264, so the line's transport is `vp8channel` with the engine dressing frames as VP9; a client reaches the SFU over ICE-TCP unless its room link asks otherwise (`?ice=udp`, `?ice=both`, [#60](https://github.com/ghostlane-project/olcrtc/issues/60)); a server joins over UDP |
| `dion` | `dion` | DION video meetings (dion.vc); both ends join as guests with no account, the room is a meeting link with guest access on (`https://dion.vc/event/abc-def-ghi`, also a bare slug or `dion://abc-def-ghi`); the transport is `vp8channel` alone (the server publishes its stream as a screen share, the client as a camera; one room holds the server and up to 9 clients); DION ends a call about every 90 minutes, sometimes sooner, and the engine rejoins at once, so connections through it break for a few seconds then |
| `ktalk` | `jitsi` | Kontur Talk (a stock Jitsi behind the space's guest-session API); both ends join as guests with no account, the room is a link of the space (`https://acme.ktalk.ru/abcdefghijkl`, the space and the room in lower case); the transport is `datachannel` alone; every join asks the API for a fresh guest session, so the engine issues the credentials again before a rejoin |
| `bitrix24` | `bitrix24` | Bitrix24 video conferences; the client joins as a guest by the conference link (`https://acme.bitrix24.ru/video/abcd1234`), with no account; a guest is let in only while the call has a host, so the server is that host and joins with a pair of tokens minted for the conference by its portal: olcrtc never signs in, it is handed the pair by a URL or a file ([configuration](configuration.md)); carries `datachannel` |
| `max` | `max` | calls of the MAX messenger (VK): a DIRECT room (created without a camera), the tunnel on the pair's data channel; the room is a join link (https://max.ru/joincall/<hash>); `auth.token` comes from the local storage of a browser logged in to MAX: in a Chrome-family browser Ctrl+Shift+C -> Application -> Local Storage -> `web.max.ru` -> the `__oneme_calls_auth_token` field, a correct value starts with `$` (a calls session key works too); the two ends of the tunnel must use different MAX accounts |
| `vkteams` | `vkteams` (the app and the Rust core also carry it as `myteam`, an accepted alias) | VK Teams video calls (Myteam, Mail.ru), the vkcalls engine parameterized for the `VK_TEAMS` client profile; guest join with the invite link, no account (`https://calls.myteam.mail.ru/join/<hash>`, the web client's `myteam.mail.ru/webim/vkcalls.html?call_id=<hash>` form or a bare hash); the lane is `vp8channel` (`videochannel` runs too from the Go client); **the room id must be the same string on client and server - the vp8channel binding token is FNV-1a of it, so use the canonical link everywhere**; each guest identity (a server, its recruits, every rejoin) takes an ordinary first name of its own; a refused join reports `link_unknown` (fb.do 1114, the link is gone), `guests_refused` (960) or `vk_error` in `/stats`; a stall is a lost link - three ICE restarts within 60 s, or six perf-stat reports in a row (30 s) the SFU leaves unanswered - so the session hangs up and rejoins as a new guest, and `/stats` reads `down` until it is back; a server hears 36 others at a time: a guest who hangs up gives the place back at once, one who vanishes when the service drops them (a minute or two), and a server that is refused a place with fewer people inside rejoins (`no_places` in the log); the wire spec is [docs/spikes/vkteams/README.md](./spikes/vkteams/README.md) |
| `none` | any by name | direct engine access: engine/URL/token from the config, `livekit` by default |

## Setting up an instance

For every carrier the config is one yaml: `provider` for the auth provider,
`transport` for the tunnel, and the provider's own fields - the room link,
an account token, a nickname. Ready-made pairs sit in
[`examples/`](./examples/), one server and one client per carrier per
transport, and [`configuration.md`](./configuration.md) walks the fields.
For Jitsi there is one more step: a pool of instances in
[`jitsi.instances.yaml`](./jitsi.instances.yaml), so a server is a room
picked from a list rather than one room forever.

A word inherited from measuring these services: one server in a room means
one shared lane for every client in it. An SFU hands each participant the
others' streams, and a room full of downloaders eats the lane together -
run heavy users in separate rooms.

## Adding a carrier

The freshest worked example is MTS Link (PR #57), and the shape to copy is
its file map:

- `internal/auth/mtslink/` - the provider. `Issue` parses the join link,
  talks the service's HTTP the way its own web client does, and returns
  `Credentials`; `Engine()` says `mtslink`. Tests run against a fake
  gateway that answers the same paths.
- `internal/engine/mtslink/` - the session. It implements
  `engine.Session` plus the capabilities it has, each asserted in one
  `var _ engine.… = (*Session)(nil)` block, and its doc comment is where
  the service's odd behaviour is written down (which candidates the SFU
  offers twice, what it refuses to forward, how receive slots fill). Read
  those of the existing engines first: they are the findings the engines
  are built around.
- `internal/engine/builtin/builtin.go` - one `register` for the provider,
  one `engine.Register` for the engine.
- `docs/examples/` - a server/client pair for each transport the carrier
  runs with, and a line in `readme.md`.
- `internal/gate/` - cells for the release gate (see [`gate.md`](./gate.md)):
  a room pool for the carrier, the provider in the default walk, thresholds
  for its lanes, and an entry in `known.go` only while an open issue owns
  a cell that fails every run.

Two rules of the road from the carriers already here. First, the service's
behaviour is the spec: probe it before writing the engine, and put what it
actually does - not what its docs say - in the engine's doc comment.
Second, every mechanism that peers negotiate (the SaluteJazz relay window,
the ICE hint of a room link) ships off until the peer shows it speaks it,
so an older app keeps its session.
