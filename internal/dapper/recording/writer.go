//this is the local recorder. receive completed spans from the instrumentation package -> write them asynchronously to a local log

package recording

import (
	"encoding/json"
	"errors"
	"io"
	"sync"

	"github.com/dexisback/dappper/internal/dapper/trace"
)

//flow: instrumentation calls writeSpan -> writeSpan queues the completed spans and returns -> a background goroutine writes the spans to the local log -> close drains the queue and waits for the writer to finish

// writer asynchronously writes completed spans to a local log:
type Writer struct {
	out io.Writer
	// queue chan *trace.Span
	queue chan SpanRecord
	done  chan struct{}

	mu     sync.Mutex
	closed bool
	errMu  sync.Mutex
	err    error
}

// bufferSize controls how many spans can be queued before
func NewWriter(out io.Writer, bufferSize int) (*Writer, error) {
	if out == nil {
		return nil, errors.New("writer output cannot be nil")
	}

	if bufferSize <= 0 {
		return nil, errors.New("buffer size must be greater than zero")
	}

	w := &Writer{
		out:   out,
		queue: make(chan SpanRecord, bufferSize),
		done:  make(chan struct{}),
	}

	go w.writeLoop()

	return w, nil
}

func (w *Writer) WriteSpan(span *trace.Span) error {
	if span == nil {
		return errors.New("cannot record a nil span")
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return errors.New("writer is closed")
	}
	w.errMu.Lock()
	err := w.err
	w.errMu.Unlock()

	if err != nil {
		return err
	}

	w.queue <- ToRecord(span)
	return nil
}

func (w *Writer) Close() error {
	w.mu.Lock()

	if !w.closed {
		w.closed = true
		close(w.queue)
	}

	w.mu.Unlock()

	<-w.done
	w.errMu.Lock()
	defer w.errMu.Unlock()

	return w.err
}

// consume queued spans and serialise them as jsons:
func (w *Writer) writeLoop() {
	defer close(w.done)

	encoder := json.NewEncoder(w.out)

	for span := range w.queue {
		w.errMu.Lock()
		writeErr := w.err
		w.errMu.Unlock()

		if writeErr != nil {
			continue
		}

		if err := encoder.Encode(span); err != nil {
			w.errMu.Lock()

			if w.err == nil {
				w.err = err
			}

			w.errMu.Unlock()
		}
	}
}
