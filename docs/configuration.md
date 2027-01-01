<div align="center">

<img src="https://github.com/openlibrecommunity/material/blob/master/olcrtc.png" width="250" height="250">

![License](https://img.shields.io/badge/license-WTFPL-0D1117?style=flat-square&logo=open-source-initiative&logoColor=green&labelColor=0D1117)
![Golang](https://img.shields.io/badge/-Golang-0D1117?style=flat-square&logo=go&logoColor=00A7D0)

[RU](configuration.ru.md) / **EN**

</div>


# YAML configuration

`olcrtc` reads runtime settings from a single YAML file. The CLI takes exactly one argument - the path to the config; there are no separate CLI flags for mode, transport and provider anymore.

```bash
olcrtc /etc/olcrtc/server.yaml
olcrtc /etc/olcrtc/client.yaml
```

Ready-made examples:

- [`server.jitsi.datachannel.yaml`](./examples/server/server.jitsi.datachannel.yaml) - jitsi + datachannel srv
- [`client.jitsi.datachannel.yaml`](./examples/client/client.jitsi.datachannel.yaml) - jitsi + datachannel cnc
- [`server.jitsi.videochannel.yaml`](./examples/server/server.jitsi.videochannel.yaml) - jitsi + videochannel srv
- [`client.jitsi.videochannel.yaml`](./examples/client/client.jitsi.videochannel.yaml) - jitsi + videochannel cnc
- [`server.jitsi.seichannel.yaml`](./examples/server/server.jitsi.seichannel.yaml) - jitsi + seichannel srv
- [`client.jitsi.seichannel.yaml`](./examples/client/client.jitsi.seichannel.yaml) - jitsi + seichannel cnc
- [`server.jitsi.vp8channel.yaml`](./examples/server/server.jitsi.vp8channel.yaml) - jitsi + vp8channel srv
- [`client.jitsi.vp8channel.yaml`](./examples/client/client.jitsi.vp8channel.yaml) - jitsi + vp8channel cnc
- [`server.telemost.datachannel.yaml`](./examples/server/server.telemost.datachannel.yaml) - telemost + datachannel srv
- [`client.telemost.datachannel.yaml`](./examples/client/client.telemost.datachannel.yaml) - telemost + datachannel cnc
- [`server.telemost.videochannel.yaml`](./examples/server/server.telemost.videochannel.yaml) - telemost + videochannel srv
- [`client.telemost.videochannel.yaml`](./examples/client/client.telemost.videochannel.yaml) - telemost + videochannel cnc
- [`server.telemost.seichannel.yaml`](./examples/server/server.telemost.seichannel.yaml) - telemost + seichannel srv
- [`client.telemost.seichannel.yaml`](./examples/client/client.telemost.seichannel.yaml) - telemost + seichannel
- [`server.telemost.vp8channel.yaml`](./examples/server/server.telemost.vp8channel.yaml) - telemost + vp8channel srv
- [`client.telemost.vp8channel.yaml`](./examples/client/client.telemost.vp8channel.yaml) - telemost + vp8channel cnc
- [`server.wbstream.datachannel.yaml`](./examples/server/server.wbstream.datachannel.yaml) - wbstream + datachannel srv
- [`client.wbstream.datachannel.yaml`](./examples/client/client.wbstream.datachannel.yaml) - wbstream + datachannel cnc
- [`server.wbstream.videochannel.yaml`](./examples/server/server.wbstream.videochannel.yaml) - wbstream + videochannel srv
- [`client.wbstream.videochannel.yaml`](./examples/client/client.wbstream.videochannel.yaml) - wbstream + videochannel cnc
- [`server.wbstream.seichannel.yaml`](./examples/server/server.wbstream.seichannel.yaml) - wbstream + seichannel srv
- [`client.wbstream.seichannel.yaml`](./examples/client/client.wbstream.seichannel.yaml) - wbstream + seichannel cnc
- [`server.wbstream.vp8channel.yaml`](./examples/server/server.wbstream.vp8channel.yaml) - wbstream + vp8channel srv
- [`client.wbstream.vp8channel.yaml`](./examples/client/client.wbstream.vp8channel.yaml) - wbstream + vp8channel cnc
- [`server.vkteams.videochannel.yaml`](./examples/server.vkteams.videochannel.yaml) - vkteams + videochannel srv
- [`client.vkteams.videochannel.yaml`](./examples/client.vkteams.videochannel.yaml) - vkteams + videochannel cnc
- [`server.vkteams.vp8channel.yaml`](./examples/server.vkteams.vp8channel.yaml) - vkteams + vp8channel srv (a lane servers run)
- [`client.vkteams.vp8channel.yaml`](./examples/client.vkteams.vp8channel.yaml) - vkteams + vp8channel cnc
- [`failover.yaml`](./examples/failover.yaml) - failover

## Schema

| YAML path | Meaning |
|---|---|
| `mode` | `srv`, `cnc` or `gen` |
| `auth.provider` | `jitsi`, `telemost`, `wbstream`, `salutejazz`, `vkcalls`, `mtslink`, `dion`, `ktalk`, `bitrix24`, `max`, `vkteams`, `none` |
| `auth.token` | optional pre-issued provider account token |
| `auth.pair_url` | server only, `bitrix24` only: an https URL the server asks for the host pair at a join; `POST` with the body `{"room":"acme.bitrix24.ru/abcd1234"}` and the key from the environment variable `OLCRTC_BITRIX24_PAIR_KEY` in the header `X-Olcrtc-Pair-Key`; the answer is `{"call_token":"...","user_token":"...","reuse_secs":N}`, and a pair may be used again without asking for `reuse_secs` seconds (0 to 86400). 429 and 5xx count as no answer: the pair held from before is tried; any other refusal drops it |
| `auth.pair_file` | server only, `bitrix24` only: a file with the same JSON, read at every join; on Linux and macOS it must be closed to group and others (mode 0600). Exactly one of `auth.pair_url` and `auth.pair_file` is set on a `bitrix24` server, and neither on a client |
| `room.id` | room ID/URL for the chosen provider |
| `room.channel` | optional channel ID for peer-routing scenarios |
| `crypto.key` / `crypto.key_file` | shared key: 64 hex chars, directly or from a file |
| `crypto.keys` / `crypto.keys_file` | server only: a list of keys, each 64 hex chars, inline or one per line in a file; the key a client's first record authenticates under is pinned for that client |
| `crypto.identity` / `crypto.identity_file` | server only, optional: the server's own identity, an Ed25519 seed of 64 hex chars, directly or kept in a file (see [Server identity](#server-identity)) |
| `crypto.server_key` | client only, optional: the server's public key, 64 hex chars; the client then takes no server that does not prove it holds the identity |
| `net.transport` | `datachannel`, `vp8channel`, `seichannel`, `videochannel` |
| `net.dns` | DNS resolver in `host:port` form |
| `net.ice_local_ip` | server only: one local IPv4 address, the address ICE gathers on: host candidates and the bases of the UDP reflexive and relay ones; TCP and TLS TURN are dialed by the routing table. What the key bounds is the number of allocations: on a host with many local addresses a server otherwise makes a TURN allocation per address, server and transport, and far from the carrier the checks of all those pairs outlast the room's patience, so the join times out. Empty, the default, gathers on every address as before. A value that is not one IPv4 address (an IPv4-mapped form is unmapped first), or is unspecified, loopback, multicast, the broadcast address or link-local, fails the load when it is the top-level one; in a failover profile it makes that profile invalid, and a reload skips it with a log line. An address that is on no interface, or only on one that is down, loopback, or a tunnel the protected net hides from ICE (`tun`, `utun`, `ppp`, `pptp`), fails the start, and the error says which |
| `net.ice_udp_ports` | server only: a range of local UDP ports, `30000-39999`, that ICE takes the ports of its host and server reflexive candidates from. Set it to a range the host's firewall lets in. Where a firewall drops unasked packets and the media server is the one that sends first (some media servers offer an address nobody outside can reach and call from another), the direct way never comes up and the call runs through a TURN relay for as long as it lasts; from a port that is let in it goes directly. The socket towards a TURN server only dials out and takes any port. Empty, the default, takes any free port as before. The range is at least 100 ports wide and lies within 1024 to 65535: every address, reflexive server and rejoin takes a port of its own. Any other value fails the load when it is the top-level one; in a failover profile it makes that profile invalid |
| `dtls.profile` | fixed DTLS ClientHello profile of the engine handshake: empty or `off` keeps the stock handshake; the one shipped id is `chrome-linux-138-compat-v1` (Chrome 138's cipher list minus what Pion cannot speak); an unknown name is rejected before dialing; a failover profile may override it, and an explicit `off` overrides an inherited profile |
| `socks.host` / `socks.port` | local SOCKS5 listener in `mode: cnc` |
| `socks.user` / `socks.pass` | optional auth for incoming SOCKS5 connections |
| `socks.proxy_addr` / `socks.proxy_port` | outbound SOCKS5 proxy on the server side |
| `socks.proxy_user` / `socks.proxy_pass` | optional auth for the upstream proxy (RFC 1929) |
| `engine.name` / `engine.url` / `engine.token` | direct engine mode, only when `auth.provider: none` |
| `video.*` | `videochannel` settings |
| `vp8.*` | `vp8channel` settings |
| `sei.*` | `seichannel` settings |
| `liveness.interval` | ping interval over the control stream, default `10s` |
| `liveness.timeout` | pong timeout, default `15s` |
| `liveness.failures` | how many pongs may be missed before rebuild, default `4` |
| `lifecycle.max_session_duration` | planned session rebuild, e.g. `6h`; empty = disabled |
| `traffic.max_payload_size` | limit of the encrypted wire-message; `0` = transport limit |
| `traffic.min_delay` / `traffic.max_delay` | optional send pacing, e.g. `5ms` / `30ms` |
| `udp.enabled` | opt in to the lossy SOCKS5 UDP ASSOCIATE relay (calls, games); off unless `true` |
| `udp.disabled` | `true` wins over `enabled` |
| `udp.max_flows` | concurrent UDP flows per side, default 1024 |
| `route.direct` | client only: rules for destinations dialed directly instead of through the tunnel - `domain:<name>`, `full:<name>`, an address or a CIDR prefix, one per entry; empty = everything through the tunnel |
| `route.direct_file` | the same rules from a file, one per line, `#` comments allowed; read relative to the YAML file and appended to `route.direct` |
| `gen.amount` | `gen` mode: how many rooms to create |
| `profiles[]` | list of failover profiles for `srv`/`cnc` |
| `failover.retry_delay` | pause before the next profile, e.g. `2s` |
| `failover.max_cycles` | how many full passes over the profiles to do; `0` = infinite |
| `data` | optional: directory holding `names`/`surnames` files that override the built-in display-name dictionaries. Resolved relative to the YAML file |
| `debug` | verbose logging |
| `stats.listen` | loopback address serving `GET /stats` with per-key byte totals, e.g. `127.0.0.1:9464`; empty disables. A non-loopback address is refused at start unless `stats.allow_non_loopback: true` (the endpoint has no authentication). The body also says `link` (`connecting`, `up`, `down`) and, while the link is not `up`, `reason`: the code a service gave for refusing the join (`vkteams`: `link_unknown`, `guests_refused`, `vk_error`); a network failure gives none. A server with an identity says its public half as `server_key` (see [Server identity](#server-identity)). A `vkteams` link the engine finds lost on its own (an ICE restart loop, a silent SFU, a failed peer connection, a closed socket) reads `down` from that moment until its rejoin is back |
| `access_log` | server only: a FIFO the server writes an access line to for every stream it opens and every new UDP destination of a session (see [Access lines](#access-lines)). Resolved relative to the YAML file; empty, the default, writes nothing |

`crypto.key_file` is read relative to the YAML file. You cannot set `crypto.key` and `crypto.key_file` at the same time.

`crypto.keys` and `crypto.keys_file` (read relative to the YAML file, `#` comments and blank lines skipped) give a server a ring of keys; they cannot be combined with `crypto.key`, `crypto.key_file` or each other, and a client (`mode: cnc`) always uses a single `crypto.key`:

```yaml
crypto:
  keys:
    - "0011...eeff"   # the room key
    - "aabb...8899"   # a per-user key
```

A server whose keys are in `crypto.keys_file` reads the file again on `SIGHUP`, with the same rules as at start, and swaps the ring in place: a new key pairs at once, a connected peer whose key is still in the file keeps running, and a peer whose key was removed is closed. A file that cannot be read, holds a bad key or holds no key stops the server with an error, so that its supervisor starts it again from the file. With inline `crypto.keys` or a single `crypto.key` there is nothing to reload: `SIGHUP` only logs that.

## Server statistics

With `stats.listen` enabled, `GET /stats` reports cumulative payload bytes in `keys` by key ID and in `total` across those keys. Both include open TCP streams and UDP flows. `up` counts bytes forwarded from clients to destinations and `down` counts bytes sent back. Closing a flow does not add its bytes again.

`activeSessions` counts authenticated tunnel sessions, including idle ones. A client can have several sessions. A server with `link` set to `up` and `activeSessions` equal to zero is in the room with no authenticated clients.

The `Olcrtc-Meter-Epoch` response header holds a UUID for the lifetime of the meter. If it changes between polls, the counters started over. Use the new values as bytes since the reset, even if they exceed the previous sample. Counts are held in memory.

## Server identity

A room key says who may be in the room. It does not say which of the key's holders is the server. A server with an identity of its own can prove that:

```yaml
crypto:
  key: "REPLACE_ME_WITH_64_HEX_CHARS"
  identity_file: server.identity   # written on the first start when missing, mode 0600
```

```sh
olcrtc -server-key server.yaml     # prints the public half, 64 hex chars
```

The server also logs the public half at start (`server key: ...`) and gives it as `server_key` in `GET /stats`. Give it to clients, as `crypto.server_key` or in a link as `server-key` ([URI format](uri.md)). A client that has it waits for a welcome signed with that identity, passes over any other answer, and when none arrives says that the server did not prove itself. A rejection is not signed, so such a client goes on asking for the whole handshake timeout before it reports one. A client without the key behaves as before.

Keep the identity file with the server: a server that loses it draws a new one, and clients that pin the old key refuse it. A file that cannot be read, or that holds something else, stops the start. `crypto.identity` takes the seed inline instead; the two cannot be set together. A server older than this feature rejects both keys as unknown, so upgrade the binary before you add them to its config.

`server_key` protects only the client that carries it, and only against a party that holds the room key and not the identity. Keep handing out one room key per person.

`mode: cnc` forbids listening on a non-loopback address (`0.0.0.0`, LAN IP etc.) unless both `socks.user` and `socks.pass` are set.

The `data` directory must contain files named `names` and `surnames`, one display-name component per line. The embedded dictionaries remain active when `data` is omitted.

## Direct routes

`route.direct` and `route.direct_file` (client only) name the destinations that bypass the tunnel. A CONNECT to a listed name or address is dialed by the client itself, over the same protected socket the provider uses, so on a phone it leaves through the physical interface. A CONNECT for an address the rules do not list is answered first and the client's first bytes are read for a TLS server name or an HTTP `Host`: a listed name found there is dialed directly, by that name; anything else takes the tunnel with those bytes replayed. With `udp.enabled`, datagrams to a listed target are relayed by the client too, and a DNS query (port 53) for a listed name is answered by the client's own resolver (`net.dns` and the network's servers) instead of through the exit. `domain:` matches the name and everything under it, `full:` the name only; a line that is not a rule fails the start.

```yaml
route:
  direct:
    - domain:ru
    - full:api.example.com
    - 10.0.0.0/8
```

## Server egress

A server never opens a TCP connection or a UDP flow for a client into its own host or its networks: loopback, private, link-local (cloud metadata included), shared CGNAT space (`100.64.0.0/10`), multicast, reserved and the other ranges Xray's freedom outbound refuses by default. A name is resolved once and judged by every address it resolves to - one refused address refuses the target - and the checked address itself is dialed, so the name is never resolved a second time. An IPv4-mapped IPv6 address is judged as the IPv4 address it reaches. With `socks.proxy_addr` a name goes to the proxy unresolved, for the proxy to resolve under its own policy; only a literal address is judged.

Without `debug` the server's log names no destination: a failed connect says why (`blocked target`, `no such host`, `connection refused`, ...) but not where, and the `traffic:` line carries the session and the byte counts. `debug: true` adds the target to every connect.

## Access lines

An operator's agent can count what the users of an exit open, to tell abuse from use, and for Xray it reads Xray's own access lines. With `access_log` a server writes the same lines for olcRTC, to the FIFO at that path:

```yaml
access_log: /run/olcrtc/access.fifo
```

It writes one line for every stream it opens, once the dial to the destination has succeeded (a target the egress policy refuses, or that does not answer, has no line), and one for every UDP destination a session had not used before. The line is Xray's access line:

```text
2026/11/03 15:04:05.123456 from olcrtc accepted tcp:example.com:443 [olcrtc-telemost -> direct] email: 0123456789abcdef@olcrtc
```

`udp:` stands for a UDP destination, `telemost` is the carrier of the instance (`auth.provider`), and the email is the key's id: the first 16 hex characters of the sha256 of the key's 32 bytes, the id `/stats` counts the key under, never the key. The line names no client address. A session's UDP destinations are remembered up to 4096; past that, a destination the set does not hold is written each time a flow to it opens.

The path must be a FIFO, and the server opens it only if it is one: `stat`, then `open` with `O_WRONLY|O_NONBLOCK`. With no process reading it, or on any other error, the server writes no line and tries again at most every 10 seconds; a write that finds the pipe full drops the line, and a reader that leaves is waited for the same way. Every line is one write of at most 512 bytes, so a reader gets whole lines. Nothing waits for the reader: a reader that stalls costs lines, never speed. The server writes a destination to this FIFO and nowhere else - not to stderr, not to the debug log - and with no `access_log` it behaves exactly as it did.

## Config schema migration

For one migration cycle the strict loader accepts the deprecated fields `link`, `ffmpeg`, `video.bitrate` and `video.hw`. All four fields are ignored by the current runtime and will be removed in the next config schema. Delete them from persisted configs. Other unknown or misspelled fields still cause a load error.

## Wire compatibility

Each session has keys of its own. The hello and the welcome carry one-time X25519 public keys, and both ends derive the session's keys from the shared secret together with the room key, so whoever gets the room key later cannot open what was recorded before. It needs both ends to be current: with an older peer on either side the session runs under the room key, as before. Nothing has to be configured.

Current builds use the OLC2 encrypted record layer. Directional HKDF-SHA256 keys, distinct data/control AEAD associated data and a shared 64-record replay window make it incompatible with the old record format. There is no legacy decoder fallback.

`seichannel` and `videochannel` use OLVC frame version 5, which adds a per-fragment checksum so a damaged fragment is retransmitted instead of acknowledged. Older frames are rejected by magic or version checks. Upgrade both tunnel endpoints together. Within version 5, `seichannel` keeps several messages in flight towards a peer whose hello announces ordered delivery, and falls back to one at a time for any other peer.

## Required minimum

### Server

> **Jitsi provider:** take instances from [`jitsi.instances.yaml`](./jitsi.instances.yaml), not from bare text. Check the host in the browser and pick a working one.

```yaml
mode: srv
auth:
  provider: jitsi
room:
  # Take the host from docs/jitsi.instances.yaml:
  # https://HOST/ROOM
  id: "https://REPLACE_ME_WITH_HOST/REPLACE_ME_WITH_ROOM_ID"
crypto:
  key: "REPLACE_ME_WITH_64_HEX_CHARS"
net:
  transport: datachannel
  dns: "8.8.8.8:53"
```

### Server for Bitrix24

A guest is let into a Bitrix24 conference only while the call has a host, so the server is the host. It never signs in to the portal: it joins with a pair of tokens, the call token and the user token, that the portal gives to a signed-in user.

1. Make a video conference on your portal, let guests in by its link, and sign in to the portal in a browser as the user who made it.
2. Open the conference's link (`https://acme.bitrix24.ru/video/abcd1234`) in that browser, do not join the call, open the developer console and run:

```js
const read = async (o) => (await fetch(location.href, o)).text();
const chatId = (await read({ credentials: 'omit' })).match(/chatId:\s*'([^']+)'/)[1];
const sessid = (await read()).match(/bitrix_sessid["']?\s*[:=]\s*["']([a-f0-9]{8,})/)[1];
const answer = await (await fetch('/bitrix/services/main/ajax.php?action=call.Call.getCallToken&sessid=' + sessid, {
  method: 'POST',
  headers: { 'X-Bitrix-Csrf-Token': sessid },
  body: new URLSearchParams({ chatId, sessid }),
})).json();
console.log(JSON.stringify({ call_token: answer.data.callToken, user_token: answer.data.userToken, reuse_secs: 0 }));
```

3. Put the printed line into a file on the server and close it to others: `chmod 600 /etc/olcrtc/pair.json`.
4. Start the server; clients join by the conference's link as guests:

```yaml
mode: srv
auth:
  provider: bitrix24
  pair_file: "/etc/olcrtc/pair.json"
room:
  id: "acme.bitrix24.ru/abcd1234"
crypto:
  key: "REPLACE_ME_WITH_64_HEX_CHARS"
net:
  transport: datachannel
  dns: "8.8.8.8:53"
```

How long a pair works:

- The portal states no lifetime. A pair stops working as soon as the same user gets a newer one for the conference, and when somebody is removed from the conference's chat. So do not run the snippet again while the server works, and do not host the call from the browser with that user.
- The file is read at every join. When the server's log says that the host pair was refused, get a new pair and replace the file. The server takes it at its next try; after several refused tries in a row it stops, then start it again.
- To run without a person, give the server `auth.pair_url` instead of the file: your own service, which holds the signed-in session and answers with a fresh pair (see [Schema](#schema)). Keep the portal's session there, never on the server that carries the traffic.

The pair lets its holder host your conference: treat it as a password.

A client keeps its guest between starts when the environment variable `OLCRTC_BITRIX24_GUEST_FILE` names a file it may write (mode 0600, no room is named in it). Set it for a client that starts often: the conference's list of people holds every guest that ever joined, and the portal refuses a new one with `user_limit_reached` when the list is full, whoever is in the call. A full conference stays full: make a new one and give its link out.

### Client

```yaml
mode: cnc
auth:
  provider: jitsi
room:
  # Take the host from docs/jitsi.instances.yaml:
  # https://HOST/ROOM
  id: "https://REPLACE_ME_WITH_HOST/REPLACE_ME_WITH_ROOM_ID"
crypto:
  key: "REPLACE_ME_WITH_64_HEX_CHARS"
net:
  transport: datachannel
  dns: "8.8.8.8:53"
socks:
  host: "127.0.0.1"
  port: 8808
```

## Liveness

After `CLIENT_HELLO` / `SERVER_WELCOME` the first smux stream stays open as an encrypted control stream. Over it `olcrtc` sends `CONTROL_PING` / `CONTROL_PONG` to check the actually working tunnel path, not just the status of the WebRTC connection.

```yaml
liveness:
  interval: 10s
  timeout: 15s
  failures: 4
```

When the threshold of missed pongs is reached, the current smux session is rebuilt. In failover mode the profile that finished after a failed reconnect hands control to the supervisor, and the supervisor tries the next profile.

## Lifecycle Rotation

`lifecycle.max_session_duration` sets a planned upper bound on the duration of a single call/session at the provider. When the time runs out, the active `srv` or `cnc` session is closed and started again with the same config.

```yaml
lifecycle:
  max_session_duration: 6h
```

The field is optional. Format is Go duration: `30m`, `2h`, `6h`. Zero and negative values are not accepted.

## Traffic Shaping

`traffic` adds a common wrapper around the chosen transport. It can limit the size of the encrypted message and add a small delay before sending. Data is not truncated: if the payload does not fit the effective limit, the send fails with an explicit error.

```yaml
traffic:
  max_payload_size: 4096
  min_delay: 5ms
  max_delay: 30ms
```

The limit is clamped to the `MaxPayloadSize` declared by the chosen transport. Client and server also reduce the smux frame size accounting for crypto overhead. A value of `0` adds no limit beyond the transport limit. If only `min_delay` is set, the delay is fixed. Use the same `traffic` settings on both sides.

## Failover Profiles

`mode: srv` and `mode: cnc` can define `profiles`. Top-level fields become shared defaults, and each profile overrides only what is specified inside it.

```yaml
mode: srv
crypto:
  key_file: ./olcrtc.key
net:
  dns: "8.8.8.8:53"

profiles:
  - name: wb-vp8
    auth:
      provider: wbstream
    room:
      id: "WB_ROOM_ID"
    net:
      transport: vp8channel

  - name: jitsi-dc
    auth:
      provider: jitsi
    room:
      id: "https://meet.example.org/olcrtc-room"
    net:
      transport: datachannel

failover:
  retry_delay: 2s
  max_cycles: 0
```

The order of profiles and the room parameters must be compatible on the server and the client. Active smux streams do not migrate between profiles; new connections can recover on the next profile.

The config file is re-read at every advance, so profiles added or removed while a session was live take effect the moment it ends, without a restart. The supervisor looks in the new list for the profile that just ran and takes the one after it; a profile the list no longer holds means the window rolled past it, and the walk continues at the head without counting a completed pass. An invalid profile is skipped with a warning rather than failing the reload, and a reload that errors or comes back empty keeps the last good list.

A client running under the supervisor gives up on a room nobody is in - its handshake fails and nothing in the room sent a frame while it ran - so the supervisor can move to the next profile. A peer that is in the room and silent, and a single-profile config, are retried for as long as olcrtc runs.

## mode: gen

`gen` is kept for providers that implement room creation via an API.

`salutejazz` is the one built-in provider that does: `-mode gen` creates a room
with a single anonymous POST and prints it as `<code>:<password>`, which is what
`room.id` takes.

The others do not create rooms through `olcrtc`: for `telemost` and `wbstream`
create the room on the service site and paste it into `room.id`; for `jitsi`
specify the room URL; for `vkcalls` create the call in the VK app and paste
its join link (`https://vk.ru/call/join/<id>`) — `room.id` takes it verbatim;
for `mtslink` create an endless meeting («постоянная встреча») in the MTS Link
cabinet and paste its join link (`https://my.mts-link.ru/j/<owner>/<event>`),
which a guest enters with no organizer inside; for `dion` turn guest access
on for a DION meeting and paste its link (`https://dion.vc/event/abc-def-ghi`,
a bare slug or `dion://abc-def-ghi` also work): both ends join as guests, with
no DION account or secret; for `ktalk` turn guest access on for a Kontur Talk
room and paste its link (`https://acme.ktalk.ru/abcdefghijkl`, the space and
the room written in lower case) with `transport: datachannel`: both ends join
as guests, with no Kontur account or secret; for `bitrix24` make a video
conference on a Bitrix24 portal and paste its link
(`https://acme.bitrix24.ru/video/abcd1234`, or `acme.bitrix24.ru/abcd1234`) with
`transport: datachannel`: the client joins as a guest with no account, the server
as the call's host with a pair of tokens it is handed (`auth.pair_url` or
`auth.pair_file`), and olcrtc itself never signs in to the portal; for `vkteams` paste a VK Teams
call join link (`https://calls.myteam.mail.ru/join/<hash>`, a bare hash or
the web client's `call_id` form also work): both ends join as guests, with
no account or secret, and the engine waits for the room's SERVER topology
the way the vkcalls engine does.

A fresh VK room keeps its first participants in DIRECT topology: two alone
never switch it, a third simultaneous participant does, and SERVER sticks
for the room after that. The engine handles this itself: while it waits it
recruits signaling-only guest joins (at most two, dropped the moment the
switch arrives), so a server alone in a fresh room proceeds as soon as its
recruits — or the client and one recruit — make the third participant.
