# 错误

[English](../../reference/errors.md) | 中文

## 会返回的错误

| 错误                       | 什么时候返回                                   | 怎么判断                                                                          |
| -------------------------- | ---------------------------------------------- | --------------------------------------------------------------------------------- |
| `ErrNetworkClosed`         | 在已关闭的连接上读写；快速路径等锁时连接被关闭 | `errors.Is(err, blazewave.ErrNetworkClosed)`，或 `blazewave.IsNetworkClosed(err)` |
| `ErrEventLoopOwnsRead`     | 在服务端事件连接上调用 `Read` / `Reader`       | `errors.Is`                                                                       |
| `CloseError{Code, Reason}` | 收到对端 close 帧后的读写                      | `blazewave.CloseStatus(err)` 返回状态码，不是 `CloseError` 时返回 -1              |
| ctx 的错误                 | 通用路径上 ctx 超时或取消                      | `errors.Is(err, context.DeadlineExceeded)`                                        |
| 包装过的网络错误           | 写套接字失败，例如对端重置                     | `IsNetworkClosed(err)` 能识别常见的关闭类错误                                     |

`IsNetworkClosed` 认为以下情况是“连接已经不能用了”：`ErrNetworkClosed`、`net.ErrClosed`、`io.EOF`、`io.ErrClosedPipe`、`io.ErrUnexpectedEOF`，以及错误信息里含 `use of closed network connection`、`file already closed`、`connection reset by peer` 的错误。broken pipe 不在其中，需要自己判断（例如 `errors.Is(err, syscall.EPIPE)`）。

## 已声明但当前不会返回的错误

`errors.go` 里还声明了 `ErrConnectionClosed`、`ErrConnectionBroken`、`ErrBrokenPipe`、`ErrWriteBrokenPipe`、`ErrReceivedCloseFrame`、`ErrUnexpectedClose`、`ErrReadTimeout`、`ErrReadCancelled`、`ErrReadLimitExceeded`、`ErrReadEOF`、`ErrWriteTimeout`、`ErrWriteCancelled`、`ErrWriteLimitExceeded`、`ErrInvalidControlFrame`、`ErrPingTimeout`、`ErrPongTimeout`、`ErrProtocolViolation`、`ErrInvalidHandshake`、`ErrUnsupportedVersion`、`ErrInvalidFrame`、`ErrInvalidStatusCode`、`ErrInvalidOpcode`、`ErrInvalidRSV`、`ErrInvalidPayload`、`ErrConfiguration`。

当前版本的代码不会返回这些值，用 `errors.Is` 判断它们永远是 false；基于它们的 `Is*` 辅助函数（例如 `IsConfigurationError`）同理。请改用上表的判断方式。
