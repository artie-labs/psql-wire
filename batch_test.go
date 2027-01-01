package wire

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"testing"

	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jeroenrinzema/psql-wire/pkg/buffer"
	"github.com/jeroenrinzema/psql-wire/pkg/types"
	"github.com/neilotoole/slogt"
	"github.com/stretchr/testify/require"
)

type batchRecorder struct {
	output       bytes.Buffer
	commands     []Command
	ends         []int
	reads        int
	stopRead     int
	failed       error
	reject       int
	stopOnError  bool
	portalCloses int
	closesAtEnd  int
}

func (r *batchRecorder) BeforeRead() error {
	r.reads++
	if r.reads == r.stopRead {
		return io.ErrClosedPipe
	}
	return nil
}
func (r *batchRecorder) AdmitCommand(c Command) error {
	r.commands = append(r.commands, c)
	if len(r.commands) == r.reject {
		return io.ErrClosedPipe
	}
	return nil
}
func (r *batchRecorder) ReadFailed(err error) error {
	r.failed = err
	if r.stopOnError {
		return fmt.Errorf("stop reading: %w", err)
	}
	return nil
}
func (r *batchRecorder) BatchEnded() {
	r.closesAtEnd = r.portalCloses
	r.ends = append(r.ends, r.output.Len())
}

func (r *batchRecorder) run(t *testing.T, input []byte) error {
	t.Helper()
	logger := slogt.New(t)
	server, err := NewServer(nil, Logger(logger))
	require.NoError(t, err)
	session := &Session{Server: server, Statements: server.Statements(), Portals: server.Portals()}
	session.Portals = &recordClose{session.Portals, r}
	return session.consumeCommands(WithBatchLifecycle(context.Background(), r), nil, buffer.NewReader(logger, bytes.NewReader(input), 4096), buffer.NewWriter(logger, &r.output))
}

func TestBatchLifecycle(t *testing.T) {
	var input []byte
	for _, m := range []pgproto3.FrontendMessage{
		&pgproto3.Flush{}, &pgproto3.Sync{},
		&pgproto3.Execute{Portal: "missing"}, &pgproto3.Parse{}, &pgproto3.Sync{},
		&pgproto3.Close{ObjectType: 'S', Name: "missing"},
	} {
		input = m.Encode(input)
	}
	var r batchRecorder
	require.ErrorIs(t, r.run(t, input), io.EOF)
	require.ErrorIs(t, r.failed, io.EOF)
	require.Equal(t, 11, r.reads)
	require.Equal(t, []Command{
		{Type: types.ClientFlush}, {Type: types.ClientSync},
		{Type: types.ClientExecute, StartsBatch: true}, {Type: types.ClientParse, Discarded: true}, {Type: types.ClientSync},
		{Type: types.ClientClose, StartsBatch: true},
	}, r.commands)
	require.Len(t, r.ends, 2)
	require.True(t, bytes.HasSuffix(r.output.Bytes()[:r.ends[0]], []byte("Z\x00\x00\x00\x05I")))
	require.Equal(t, r.output.Len(), r.ends[1])
}

func TestBatchRejectionAndPartialInput(t *testing.T) {
	input := (&pgproto3.Parse{}).Encode(nil)
	r := batchRecorder{reject: 1}
	require.ErrorIs(t, r.run(t, input), io.ErrClosedPipe)
	require.Empty(t, r.ends)
	require.Equal(t, 6, r.output.Len()) // initial ReadyForQuery only
	var partial batchRecorder
	require.ErrorIs(t, partial.run(t, input[:len(input)-1]), io.ErrUnexpectedEOF)
	require.Empty(t, partial.commands)
	require.Empty(t, partial.ends)
}

func TestStopAfterIdleTypeByte(t *testing.T) {
	r := batchRecorder{stopRead: 2}
	require.ErrorIs(t, r.run(t, []byte{'Q'}), io.ErrClosedPipe)
	require.NoError(t, r.failed)
	require.Empty(t, r.commands)
}

// Fail only the response to Sync, after the initial ReadyForQuery.
type failSecondReady struct {
	*batchRecorder
}

func (w failSecondReady) Write(p []byte) (int, error) {
	if len(p) > 0 && p[0] == 'Z' && w.output.Len() > 0 {
		return 0, io.ErrClosedPipe
	}
	return w.output.Write(p)
}

func TestBatchEndsOnReadyWriteFailure(t *testing.T) {
	logger := slogt.New(t)
	server, err := NewServer(nil, Logger(logger))
	require.NoError(t, err)
	session := &Session{Server: server, Statements: server.Statements(), Portals: server.Portals()}
	input := (&pgproto3.Close{ObjectType: 'S', Name: "missing"}).Encode(nil)
	input = (&pgproto3.Sync{}).Encode(input)
	var r batchRecorder
	err = session.consumeCommands(WithBatchLifecycle(context.Background(), &r), nil, buffer.NewReader(logger, bytes.NewReader(input), 4096), buffer.NewWriter(logger, failSecondReady{&r}))
	require.ErrorIs(t, err, io.ErrClosedPipe)
	require.Len(t, r.ends, 1)
	require.False(t, session.batchOpen)
}

type recordClose struct {
	PortalCache
	r *batchRecorder
}

func (p *recordClose) Close() {
	p.PortalCache.Close()
	p.r.portalCloses++
}

func TestBatchDisconnectClosesPortalsFirst(t *testing.T) {
	var r batchRecorder
	input := (&pgproto3.Close{ObjectType: 'S', Name: "missing"}).Encode(nil)
	require.ErrorIs(t, r.run(t, input), io.EOF)
	require.Len(t, r.ends, 1)
	// The initial idle ReadyForQuery and session cleanup both close portals.
	require.Equal(t, 2, r.closesAtEnd)
}

func TestBatchOversizedBind(t *testing.T) {
	input := (&pgproto3.Close{ObjectType: 'S', Name: "missing"}).Encode(nil)
	input = (&pgproto3.Bind{Parameters: [][]byte{make([]byte, 5000)}}).Encode(input)
	t.Run("recover through Sync", func(t *testing.T) {
		var r batchRecorder
		more := (&pgproto3.Execute{}).Encode(input)
		more = (&pgproto3.Sync{}).Encode(more)
		require.ErrorIs(t, r.run(t, more), io.EOF)
		require.Len(t, r.ends, 1)
		require.Equal(t, Command{Type: types.ClientExecute, Discarded: true}, r.commands[len(r.commands)-2])
		require.Equal(t, r.output.Len(), r.ends[0])
	})
	t.Run("terminal hook error", func(t *testing.T) {
		r := batchRecorder{stopOnError: true}
		require.ErrorIs(t, r.run(t, input), buffer.ErrMessageSizeExceeded)
		require.Len(t, r.ends, 1)
	})
	t.Run("short body", func(t *testing.T) {
		var r batchRecorder
		require.ErrorIs(t, r.run(t, input[:len(input)-1]), io.ErrUnexpectedEOF)
		require.ErrorIs(t, r.failed, io.ErrUnexpectedEOF)
		require.Len(t, r.ends, 1)
	})
}

func TestBatchTerminateStopsReading(t *testing.T) {
	logger := slogt.New(t)
	server, err := NewServer(nil, Logger(logger))
	require.NoError(t, err)
	session := &Session{Server: server, Statements: server.Statements(), Portals: server.Portals()}
	input := (&pgproto3.Terminate{}).Encode(nil)
	conn, peer := net.Pipe()
	defer func() { _ = peer.Close(); _ = conn.Close() }()
	var r batchRecorder
	err = session.consumeCommands(WithBatchLifecycle(context.Background(), &r), conn, buffer.NewReader(logger, bytes.NewReader(input), 4096), buffer.NewWriter(logger, &r.output))
	require.ErrorIs(t, err, io.EOF)
	require.NoError(t, r.failed)
	require.Equal(t, 2, r.reads)
}
