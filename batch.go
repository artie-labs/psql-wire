package wire

import (
	"context"

	"github.com/jeroenrinzema/psql-wire/pkg/buffer"
	"github.com/jeroenrinzema/psql-wire/pkg/types"
)

// Command describes a complete top-level message before dispatch. COPY data
// consumed by an executing statement is part of that statement.
type Command struct {
	Type types.ClientMessage
	// StartsBatch is set on the first Parse, Bind, Describe, Execute or Close
	// since the last ReadyForQuery. Flush and Sync alone do not start a batch.
	StartsBatch bool
	// Discarded means an earlier extended query error requires skipping
	// this message until Sync.
	Discarded bool
}

// BatchLifecycle lets a session enforce admission and deadlines without
// inspecting buffered or encrypted bytes. Calls are synchronous on the
// command loop. Implementations must not call Server.Close from a callback.
type BatchLifecycle interface {
	// BeforeRead runs before waiting for the next top-level message.
	// Outside a batch it runs again after the type byte, so an idle
	// connection can be refused without waiting for a partial body.
	// An error ends the session.
	BeforeRead() error
	// AdmitCommand can reject a complete message by returning an error.
	// Rejection ends the session without dispatching that message.
	AdmitCommand(Command) error
	// ReadFailed may return a terminal error (for example after sending a
	// shutdown response). Returning nil preserves normal wire error handling.
	ReadFailed(error) error
	// BatchEnded runs once for each accepted StartsBatch, after writing
	// ReadyForQuery or on command loop exit, including a failed write.
	// It does not imply commit or delivery to the client.
	BatchEnded()
}

type batchLifecycleKey struct{}

// WithBatchLifecycle installs a per-connection lifecycle from session
// middleware. Stop admitting new batches and wait for admitted batches
// before calling Server.Close, which still stops individual commands.
func WithBatchLifecycle(ctx context.Context, lifecycle BatchLifecycle) context.Context {
	return context.WithValue(ctx, batchLifecycleKey{}, lifecycle)
}

func (srv *Session) admitCommand(t types.ClientMessage) error {
	start := !srv.batchOpen && isExtendedQueryMessage(t) && t != types.ClientSync && t != types.ClientFlush
	err := srv.lifecycle.AdmitCommand(Command{Type: t, StartsBatch: start, Discarded: srv.discards(t)})
	if err == nil && start {
		srv.batchOpen = true
	}
	return err
}

func (srv *Session) discards(t types.ClientMessage) bool {
	return srv.discardUntilSync && t != types.ClientSync && t != types.ClientTerminate
}

func (srv *Session) endBatch() {
	if srv.batchOpen {
		srv.batchOpen = false
		srv.lifecycle.BatchEnded()
	}
}

func (srv *Session) readCommand(reader *buffer.Reader) (types.ClientMessage, int, error) {
	l := srv.lifecycle
	if l == nil {
		return reader.ReadTypedMsg()
	}
	if err := l.BeforeRead(); err != nil {
		return 0, 0, err
	}
	t, err := reader.ReadType()
	var length int
	if err == nil {
		if !srv.batchOpen {
			if stop := l.BeforeRead(); stop != nil {
				return 0, 0, stop
			}
		}
		length, err = reader.ReadUntypedMsg()
	}
	if err != nil {
		if stop := l.ReadFailed(err); stop != nil {
			return 0, 0, stop
		}
		return 0, 0, err
	}
	return t, length, srv.admitCommand(t)
}
