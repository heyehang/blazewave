# Write pre-encoded frames

English | [中文](../zh/how-to/write-prebuilt-frames.md)

This page explains how to send the same message to many server connections efficiently: encode it once, with one system call per connection.

## When to use this

A plain `conn.Write` builds the frame for that connection every time. If the same message must go to N connections, you can encode the complete WebSocket frame once and then call `WriteFrame` on each connection. This is how broadcast works in [BlazeWave Pulse](https://github.com/heyehang/blazewave-pulse).

## Encode once, write to many connections

```go
frame := blazewave.AppendServerFrame(nil, blazewave.MessageBinary, payload)

for _, c := range conns {
	if err := c.WriteFrame(context.Background(), frame); err != nil {
		// the connection is gone or the write failed; remove it according to your logic
	}
}
```

`AppendServerFrame` produces an unmasked server frame. `frame` must not be modified or reused before `WriteFrame` returns.

## Write multiple frames at once

When several messages are queued on the same connection:

```go
err := c.WriteFrames(ctx, [][]byte{frame1, frame2, frame3})
```

The frames are copied into one buffer and written in a single system call. If you have unencoded messages, use `WriteFrameBatch`:

```go
err := c.WriteFrameBatch(ctx, blazewave.MessageBinary, [][][]byte{
	{header1, body1},
	{header2, body2},
})
```

Each message can consist of multiple parts (for example, a separate header and body) without concatenating them first. For a single message, use `WriteParts(ctx, typ, header, body)`.

## Fast path conditions

When all three conditions below hold, these methods use the direct-write fast path: one system call, without borrowing a write buffer.

| Condition                                                 | When not met                                                       |
| --------------------------------------------------------- | ------------------------------------------------------------------ |
| Server connection                                         | `WriteFrame` returns an error; client frames must be masked        |
| No compression negotiated                                 | Uses the generic path; each message is compressed and then written |
| `ctx` has no `Done` (for example, `context.Background()`) | Uses the generic path with a deadline, and the frame is rebuilt    |

The fast path cannot use ctx for timeouts. To keep a slow client from stalling writes, use `conn.SetWriteDeadline` to set a deadline on the socket; a write that times out returns an error. This is how Pulse handles connections that have not finished writing after more than 1 second.
