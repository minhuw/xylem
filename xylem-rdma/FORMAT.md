# Byte streams over RDMA: the format on the wire, version 1

Uses only two-sided SEND and RECV on reliable connections; no RDMA READ or WRITE.

A connection carries one byte stream in each direction. Message boundaries mean nothing to the receiver's application.
All numbers are big-endian. "Side" is either end of a connection.

## 1. Connecting
- Reliable connection (RC), set up through rdma_cm in port space RDMA_PS_TCP, with the same address and port as over TCP.
- Both sides send a hello of 16 bytes as private data, the client with its request, the server with its acceptance:

  | Bytes | Field | Value |
  |---|---|---|
  | 0-3 | magic | "XRS1" |
  | 4 | version | 1 |
  | 5 | flags | 0 |
  | 6-7 | slots | N: DATA messages this side can hold for the peer, 1 to 65,535 |
  | 8-11 | max_message | largest message this side can receive, header included, at least 64 |
  | 12-15 | reserved | 0 |

  rdma_cm may pad private data with zeros, so the hello is its first 16 bytes and what follows is ignored.

- A side has all its buffers for the connection posted before it sends its hello: N + 3 (see 3 and 4).
- A hello with another magic, version, flags or invalid values is refused with rdma_reject, whose private data is the refusing side's own hello. A server without buffers for another connection refuses the same way, with slots = 0.
  A client that refuses the server's hello may disconnect instead, if its rdma_cm has completed the connection already. A refusal can also come without a hello: nobody listens there, or the server has died.
- Both sides connect with rnr_retry_count = 0. A message that finds no buffer therefore breaks the connection at once. (With retries, rdma_cm's timer would hide the fault as a pause of up to 655 ms.) The value a side announces governs the OTHER side's sends, so a server refuses a request with another value. A client that is answered with another value refuses too, or uses 0 for its own sends all the same.
  retry_count is each side's own choice. (On Linux's software RDMA 7 means without end.)
- The server sends its first message only after ESTABLISHED, and doesn't hurry that with rdma_notify: the client may not be ready yet, and Linux can then block the server's rdma_destroy_id for more than a minute. The client's first messages can arrive before the server has seen ESTABLISHED; the server keeps them.

## 2. Messages
Every message is one SEND without immediate data: a header of 8 bytes, then the payload.

| Bytes | Field | Value |
|---|---|---|
| 0 | type | 1 DATA, 2 CREDIT, 3 END |
| 1 | flags | 0 |
| 2-3 | credits | slots handed back to the receiver of this message; may be 0 in DATA and END, at least 1 in CREDIT |
| 4-7 | length | payload bytes: at least 1 in DATA, 0 in CREDIT and END |

## 3. Slots and credits
- A side may send as many DATA messages as the peer has slots free for it: N at first, one fewer with each DATA, more with each credit received.
- A slot is free again when the application has read the whole message and its buffer is posted again. The side then owes one credit.
- Credits count as soon as the message that carries them arrives, also if it is a DATA the application hasn't read yet.
- Every DATA and every END carries all credits owed at that moment.
- As soon as a side owes at least half of its N (rounded up) and can't put them on a DATA at once (it has none to send, or no slot is free for it), it sends them in a CREDIT message. Below half it sends no CREDIT.
- CREDIT needs no slot. No more than 2 of them can be waiting at a side, so 2 extra buffers are enough. This holds only in this order: a side posts the buffer of a CREDIT again BEFORE it uses the credits from it.

## 4. Ending
- END closes one direction only: no DATA follows from its sender. It needs no slot; each side sends it at most once, so 1 extra buffer is enough.
- The other direction goes on. A side that has sent END still reads the peer's DATA and hands the slots back, now always with CREDIT, by the same rule of half its N.
- A side that has received END owes no credits any more. It may still send them. Once both sides have sent END, a CREDIT that can't be delivered any more is no error.
- The end is orderly when a side has received END. It reports the end of the stream after all bytes before it.
- A side disconnects once it has sent END, that send has completed, and it has received the peer's END. It doesn't wait for its own application to read the rest. It may stop waiting for the peer after a time limit of its own.
- The last confirmation can get lost once the peer has gone. So when a side has sent its END and received the peer's, and the connection then is disconnected or breaks, the end is orderly, even if its own last messages were never confirmed. It must not wait for that confirmation any longer. If the disconnect gets lost as well, its own time limit ends the wait, and the end is orderly too.
- If the connection goes when a side has received END but not yet sent its own, only the direction it was reading has ended orderly. Its own is broken: the application still reads everything up to the end of the stream, but it is told that the connection broke, and writes fail.
- A connection that breaks or is disconnected without a received END is an ERROR, never an end of the stream. Before it reports that, a side processes every message received earlier, and its application can still read those bytes: a last answer, then END, then a disconnect loses nothing.

## 5. Violations break the connection, with an error that names the rule
- Unknown type or flags; immediate data.
- A length that doesn't match the bytes received, or that the type can't have (0 in DATA, more than 0 in CREDIT and END).
- A message longer than the max_message of the side that receives it. The device reports this one, not always under a clear name. It must be an error, and none of its bytes may reach the application.
- A CREDIT with fewer credits than half of its sender's N, rounded up. The 2 extra buffers rest on this rule.
- Credits that would raise the slots of the side that receives them above its peer's N.
- More unread or not yet credited DATA than N; DATA after END; a second END.

Too much DATA can hurt more than its own connection if a side's connections share their receive buffers: it takes buffers that belong to others, and those can then break as well.

A side can only name what it sees. Too much DATA stays unnoticed if the application reads quickly enough, and DATA after END if the receiver has disconnected already.

## Not covered
No keepalive. A side that only waits, with no message of its own on the way, doesn't notice that the connection is gone if the peer's host dies, or if the peer's refusal or disconnect is lost and the peer doesn't stay for the repeat (after about 4 s on Linux). So whoever waits for an answer needs a time limit of its own.
