package ledger

import (
	"context"
	"fmt"
	"time"

	"go.kitva.io/kitva/internal/kitvapb"
)

// Sign is what a writer that lives says of itself over the network: its id, its term and the index of the log's end.
type Sign struct {
	Holder string `json:"holder"`
	Term   uint64 `json:"term"`
	End    uint64 `json:"end"`
}

// Sign is this ledger's. It makes no claim that the lock is this ledger's still, which Valid says.
func (l *Ledger) Sign() Sign { return Sign{Holder: l.id, Term: l.term.Load(), End: l.loaded.Load()} }

// voice is what a node that waits has heard of the lock's holder over the network since its last challenge went out.
type voice struct {
	// heard says that the holder has answered, and silent that it did not answer the last question.
	heard, silent bool
	// missed is when a holder that had answered last fell silent.
	missed time.Time
	// questions ticks when the next question is due, from a tick after the read of the lock that led to the first.
	questions *time.Ticker
}

// listen asks the holder of held over the network whether it lives, every twelfth of the validity and with as long to
// answer, and sends the journal nothing. It returns true once the holder says that the log has grown past this node's
// state, a Renew after read at the soonest, when the lock was last read, so that a node which is answered goes to the
// journal no more often than one that cannot ask. It returns false once the holder falls silent: no answer came, or
// another node or term gave it. Neither takes the lock or keeps this node from taking it: an answer only spares the reads
// that would show a holder that lives.
//
// The first question goes out a twelfth after the read of the lock that led here, since a node confirms its term, which
// answers a challenge, right before it serves.
func (l *Ledger) listen(ctx context.Context, held *kitvapb.Lock, read time.Time, v *voice) (grown bool) {
	if !v.heard {
		v.questions = time.NewTicker(l.TTL / 12)
	}
	for {
		select {
		case <-ctx.Done():
			return false
		case <-v.questions.C:
		}
		var sign Sign
		_, err := within(ctx, l.TTL/12, func(ctx context.Context) (err error) {
			sign, err = l.Ask(ctx, held.Address)
			return err
		})
		if err == nil && (sign.Holder != held.Holder || sign.Term != held.Term) {
			err = fmt.Errorf("ledger: %s answered at term %d", sign.Holder, sign.Term)
		}
		if Canceled(ctx, err) {
			return false
		}
		if err != nil {
			l.Log.WarnContext(ctx, "the lock's holder does not answer at its address; it is asked through the journal", "holder", held.Holder, "address", held.Address, "err", err)
			v.silent = true
			if v.heard {
				v.missed = time.Now()
			}
			return false
		}
		v.heard = true
		if sign.End > l.loaded.Load() && time.Since(read) >= l.Renew {
			return true
		}
	}
}
