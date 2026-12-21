# Errors

English | [中文](../zh/reference/errors.md)

## Errors that are returned

| Error                      | When it is returned                                                                                        | How to check                                                                            |
| -------------------------- | ---------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------- |
| `ErrNetworkClosed`         | Reading or writing on a closed connection; the connection is closed while the fast path waits for the lock | `errors.Is(err, blazewave.ErrNetworkClosed)`, or `blazewave.IsNetworkClosed(err)`       |
| `ErrEventLoopOwnsRead`     | Calling `Read` / `Reader` on a server event connection                                                     | `errors.Is`                                                                             |
| `CloseError{Code, Reason}` | Reads and writes after the peer's close frame is received                                                  | `blazewave.CloseStatus(err)` returns the status code, or -1 if it is not a `CloseError` |
| ctx errors                 | ctx times out or is canceled on the generic path                                                           | `errors.Is(err, context.DeadlineExceeded)`                                              |
| Wrapped network errors     | Writing to the socket fails, for example when the peer resets                                              | `IsNetworkClosed(err)` recognizes common close-type errors                              |

`IsNetworkClosed` treats the following as "the connection is no longer usable": `ErrNetworkClosed`, `net.ErrClosed`, `io.EOF`, `io.ErrClosedPipe`, `io.ErrUnexpectedEOF`, and errors whose message contains `use of closed network connection`, `file already closed` or `connection reset by peer`. Broken pipe is not included; check for it yourself (for example, `errors.Is(err, syscall.EPIPE)`).

## Errors that are declared but currently never returned

`errors.go` also declares `ErrConnectionClosed`, `ErrConnectionBroken`, `ErrBrokenPipe`, `ErrWriteBrokenPipe`, `ErrReceivedCloseFrame`, `ErrUnexpectedClose`, `ErrReadTimeout`, `ErrReadCancelled`, `ErrReadLimitExceeded`, `ErrReadEOF`, `ErrWriteTimeout`, `ErrWriteCancelled`, `ErrWriteLimitExceeded`, `ErrInvalidControlFrame`, `ErrPingTimeout`, `ErrPongTimeout`, `ErrProtocolViolation`, `ErrInvalidHandshake`, `ErrUnsupportedVersion`, `ErrInvalidFrame`, `ErrInvalidStatusCode`, `ErrInvalidOpcode`, `ErrInvalidRSV`, `ErrInvalidPayload` and `ErrConfiguration`.

The current code never returns these values, so checking for them with `errors.Is` is always false; the same applies to the `Is*` helpers based on them (for example, `IsConfigurationError`). Use the checks in the table above instead.
