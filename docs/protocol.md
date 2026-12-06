# Communication Protocol

How the tracker and the peers talk to each other. The implementation is in `common/messages.py` (framing) and `common/settings.py` (limits and timeouts).

All components use the shared communication functions in:

`common/messages.py`

```python
send_message(sock, header, data=b"")

receive_message(sock)
```

`send_message()` sends a complete framed message.

`receive_message()` receives one complete message and returns:

```python
(header, data)
```

## Message Framing

Each message consists of:

1. A 4-byte unsigned integer containing the JSON header length.
2. A UTF-8 JSON header.
3. An optional binary payload.

The 4-byte prefix uses network byte order (big-endian).

The JSON header contains a `data_length` field specifying the size of the binary payload.

The sender calculates and adds `data_length` automatically.

Control messages normally have an empty payload (`b""`).

## Message Size Limits

| Limit | Value |
|---|---:|
| Maximum JSON header | 1 MiB |
| Maximum binary payload | 1 MiB |
| Maximum normal chunk | 256 KiB |

The maximum payload is four times the configured chunk size:

```python
MAX_DATA_SIZE = 4 * CHUNK_SIZE
```

This allows a limited payload size while keeping normal chunk transfers within the limit.

## Message Types

### Peer ↔ Tracker

| Message | Purpose |
|---|---|
| REGISTER | Peer registers with tracker |
| REGISTER_ACK | Tracker acknowledges registration |
| HEARTBEAT | Peer reports that it is alive |
| GET_PEERS | Peer requests the peer list |
| PEER_LIST | Tracker returns the peer list |

### Peer ↔ Peer

| Message | Purpose |
|---|---|
| HAVE | Downloader asks which chunks a peer has; peer replies with chunk IDs |
| GET_MANIFEST | Peer requests the file manifest |
| MANIFEST | Peer returns the manifest |
| REQUEST_CHUNK | Peer requests a particular chunk |
| CHUNK | Peer sends the requested chunk |

### General

| Message | Purpose |
|---|---|
| ERROR | Communicates an error condition |

## Message Details

The exact fields and behaviour of every message.

### Peer ↔ Tracker

**1. REGISTER**

Request:

```json
{
  "type": "REGISTER",
  "peer_id": "peer_1",
  "port": 9101,
  "is_seed": true
}
```

Response:

```json
{
  "type": "REGISTER_ACK"
}
```

Fields:

- `peer_id`: Unique identifier of the peer.
- `port`: Port on which the peer accepts incoming connections.
- `is_seed`: Whether the peer initially possesses the complete file.

The peer does not send its own host address. The tracker obtains the connecting peer's IP address directly from the TCP connection:

```python
host = conn.getpeername()[0]
```

**2. HEARTBEAT**

Request:

```json
{
  "type": "HEARTBEAT",
  "peer_id": "peer_1",
  "chunks_held": 10
}
```

This is a one-way message. The tracker does not send a response.

`chunks_held` represents the number of chunks currently held by the peer, not a list of chunk IDs.

**3. GET_PEERS**

Request:

```json
{
  "type": "GET_PEERS",
  "peer_id": "peer_1"
}
```

Response:

```json
{
  "type": "PEER_LIST",
  "peers": [
    {
      "peer_id": "peer_2",
      "host": "192.168.1.20",
      "port": 9102,
      "chunks_held": 256
    }
  ]
}
```

The tracker returns registered peers except the requesting peer.

The peer records contain:

- `peer_id`
- `host`
- `port`
- `chunks_held`

A peer that is not registered receives an `ERROR` response with reason `unknown_peer`.

### Peer ↔ Peer

**4. GET_MANIFEST**

Request:

```json
{
  "type": "GET_MANIFEST"
}
```

No additional header fields are required.

**5. MANIFEST**

Response header:

```json
{
  "type": "MANIFEST"
}
```

The actual manifest is serialized as JSON and sent in the binary `data` payload, not as a `manifest` header field.

**6. HAVE**

Request:

```json
{
  "type": "HAVE"
}
```

The request contains no additional header fields.

Response:

```json
{
  "type": "HAVE",
  "chunks": [0, 1, 5, 8]
}
```

The `chunks` field contains the IDs of chunks currently held by that peer.

The downloader polls each peer every 2 seconds using this request. There are no unsolicited chunk-availability announcements.

**7. REQUEST_CHUNK**

Request:

```json
{
  "type": "REQUEST_CHUNK",
  "chunk_id": 5
}
```

Only `chunk_id` is required. There is no `request_id` field in this protocol.

**8. CHUNK**

Response header:

```json
{
  "type": "CHUNK",
  "chunk_id": 5
}
```

The requested chunk bytes are sent in the binary `data` payload.

The CHUNK response does not contain a hash. The downloader verifies the received bytes using the expected hash from the manifest.

If the requested chunk is unavailable, the peer responds with an `ERROR` message using reason `not_found`.

### General Error Message

**9. ERROR**

Example:

```json
{
  "type": "ERROR",
  "reason": "bad_request"
}
```

Standardized error reasons:

| Reason | Meaning |
|---|---|
| `not_found` | Requested chunk or manifest is not held |
| `bad_request` | Required fields are missing or invalid |
| `unknown_peer` | Tracker does not know the supplied peer ID |

`unknown_peer` applies to `GET_PEERS`, not `HEARTBEAT`, because HEARTBEAT does not receive a response.

Any request that expects a response may receive an `ERROR` instead of its normal response.

## Connection Behaviour

Tracker messages (REGISTER, GET_PEERS, HEARTBEAT) still use one TCP connection per request: each connection carries one request and, where defined, one response, then closes. HEARTBEAT is one-way and closes after the message is processed.

Peer-to-peer connections may carry several requests, one after another, each answered before the next is sent. A request is never sent before the previous reply has been fully received, so there is at most one request waiting per connection.

The downloader keeps one connection per worker thread and sends that worker's REQUEST_CHUNK requests over it one after another. Each worker has its own connection, so a peer that is served by two workers sees two connections. This avoids a new TCP handshake and a new TCP slow start for every chunk, which was expensive under network delay.

HAVE and GET_MANIFEST are small and rare. The downloader still sends each of them on its own connection.

The server closes a peer-to-peer connection that has been idle for 10 seconds. Some peers (old-style peers such as `tests/bad_peer.py`) close the connection after every reply. Before reusing a connection, the downloader therefore checks it without waiting:

- **Closed on purpose** by the peer (a normal TCP close, FIN): the downloader opens a new connection. Nothing was sent yet, so this is not a failure.
- **Reset** (RST): on Windows, a peer process that crashes resets its connections. This counts as a failure at once, so a dead peer is detected without first spending a reconnect attempt on it (a refused connection takes about 2 seconds on Windows).
- If the peer closes the connection on purpose just as a request is sent (a race with the idle timeout), the request is repeated once on a new connection. This is not counted as a failure.

The downloader closes its connection after a timeout, a connection error, a malformed message or an unexpected reply, because a late reply could otherwise arrive and put the stream out of sync. It keeps the connection after an ERROR not_found reply or a chunk whose hash does not match, because the reply was well-formed.

## TCP Receiving Behaviour

TCP does not guarantee that one `recv()` call returns an entire message.

The internal `_receive_exact()` helper repeatedly reads data until the requested number of bytes has arrived.

If the connection closes before the complete message arrives, it raises `ConnectionError`.

## Validation and Error Handling

The communication module validates:

- Header must be a dictionary.
- Every message must contain a non-empty string `type`.
- Header must be valid JSON.
- Payload length must be a non-negative integer.
- Payload must not exceed the maximum allowed size.
- Header must not exceed the maximum allowed size.

The sender also validates that the payload is bytes-like.

The original header dictionary is copied before adding `data_length`, so the caller's dictionary is not modified.

The message framing module validates general message structure. Individual handlers are responsible for validating message-specific fields.

## Error Handling

Peer communication can fail in different ways:

| Exception | Meaning | Required handling |
|---|---|---|
| ConnectionError | Connection closed before a complete message arrived | Counted as a peer failure; the chunk is retried |
| socket.timeout | Socket operation exceeded its timeout | Counted as a peer failure; the chunk is retried |
| ValueError | Invalid or malformed message | Message rejected; counted as a peer failure |

`socket.timeout` is different from `ConnectionError`. The download and upload code catches both.

A malformed message never crashes the peer process: it is rejected and handled as a failure of that peer.

## Peer Advertised IP Address

When peers run inside Docker containers, the tracker may see the container's Docker bridge or gateway address instead of the laptop's LAN IP address. This can prevent peers running on different laptops from connecting to each other.

To address this, the REGISTER message supports an optional `advertise_host` field:

- `peer_id`: Unique peer identifier.
- `port`: Peer listening port.
- `is_seed`: Whether the peer initially provides the complete file.
- `advertise_host`: Optional IPv4 or IPv6 address that other peers should use to reach this peer.

If `advertise_host` is not provided, the tracker maintains backward compatibility by using the peer's TCP connection source IP address.

**Address validation:**

The tracker validates advertised addresses using Python's `ipaddress` module.

- Invalid addresses are rejected with `ERROR bad_request`.
- Unspecified, multicast, and link-local addresses are rejected.
- By default, public addresses are rejected.
- The `ALLOW_PUBLIC_ADVERTISE` setting in `common/settings.py` controls whether public addresses are accepted. Its default value is `False`.

For multi-laptop Docker deployment, each peer should advertise its host laptop's LAN IP address rather than its internal Docker container IP. The peer reads this address from the `PEER_HOST` environment variable.

**Security limitation:** IP validation checks the format and address category, but it does not verify that a peer actually owns or can be reached at the advertised address. A malicious or incorrectly configured peer could advertise another address. The system is designed for a controlled, trusted LAN and does not authenticate peers.
