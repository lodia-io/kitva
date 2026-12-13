package ledger

// Sign is what a writer that lives says of itself over the network: its id, its term and the index of the log's end.
type Sign struct {
	Holder string `json:"holder"`
	Term   uint64 `json:"term"`
	End    uint64 `json:"end"`
}

// Sign is this ledger's. It makes no claim that the lock is this ledger's still, which Valid says.
func (l *Ledger) Sign() Sign { return Sign{Holder: l.id, Term: l.term.Load(), End: l.loaded.Load()} }
