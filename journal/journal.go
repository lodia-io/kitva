// Package journal is what Kitva asks of a store: objects, each a whole value under a key, and logs of entries
// addressed by a log's name and an index.
package journal

import (
	"context"
	"errors"
)

var (
	ErrNotFound = errors.New("journal: no such object or entry")
	ErrRefused  = errors.New("journal: the store refused the condition")
)

// MaxSegment and MaxName are the most bytes of a segment and of a whole name that Kitva sends.
const (
	MaxSegment = 100
	MaxName    = 300
)

// Journal holds Kitva's objects and logs. The key words MUST, MUST NOT, SHOULD and MAY are used as in RFC 2119.
//
// A key is segments joined by slashes, and a directory and a log's name are empty or segments each followed by a
// slash. A segment is one or more of the ASCII letters, the digits, '.', '_' and '-', and does not start with a '.'.
// A segment is at most 100 bytes and a name, slashes included, at most 300. Kitva sends no other name, and each is a
// name of its own: rule 9 holds for two that differ in any byte, in the last of 300 and in the case of a letter too,
// and no byte of a name is a pattern.
//
//  1. Outcomes. A call that returns nil MUST have taken effect. A call MUST return ErrRefused only when the store
//     evaluated the call's condition against committed state and it did not hold. Get and Read MUST return
//     ErrNotFound only when the store answered that the key or index is absent from committed state, and other
//     calls MUST NOT return it. Any other error means the outcome is not known: the write MAY still take effect,
//     later.
//  2. A journal MUST NOT report an answer that is not known as refused or as not found. A conflict (409), a server
//     error (5xx), a throttle (429), a timeout, a cancelled call, a dropped connection and a 404 that does not name
//     the key, a missing bucket's or a gateway's, are not known. A journal maps its store's answers by status and
//     code, never by class.
//  3. A refusal MAY be the caller's own write, from an attempt whose answer was lost; the caller settles every
//     refusal by reading.
//  4. Replace of a missing key MUST be refused.
//  5. Delete and Trim of something absent MUST succeed, and MUST report anything they failed to delete.
//  6. A delete reopens its key or index: the name is absent, as one never written, and a Create or Append there
//     is answered as on such a name. The caller guards against it.
//  7. Tags MUST NOT be empty, are opaque, and are passed back byte for byte. Other bytes MUST give another tag; the
//     same bytes MAY keep it. The tag a Create or a Replace returns MUST be one Replace accepts until another write
//     lands, as the tag of Get is. Kitva's probe reports an empty tag as this rule broken; its ledger takes one,
//     from a write or from Get, as an answer not known.
//  8. List returns, in any order, the objects directly under dir, a prefix that ends in a slash, as reads during the
//     call would find them: an object whose create was answered, or that a read returned, before the call MUST be
//     listed unless a delete of it may have landed since, and one whose delete was answered before the call MUST
//     NOT be unless a create of it may have landed since. A write may have landed since when it was sent since, or
//     sent earlier with an outcome that is not known. Kitva takes only the objects directly under a directory, so a
//     journal MAY list one level or all.
//  9. Each key and each index MUST be atomic and linearizable: a read returns one write's bytes, two conditional
//     writes never both succeed against the same state, and a write that was answered, or that a read has returned,
//     is seen by every later call from any process.
//  10. Every write MUST be durable, within the failure domain the journal states, once any call has observed it,
//     answered or returned by a read. A store that can show a commit before it is durable is outside this contract
//     unless the journal reads only what is durable; so are asynchronous replication with failover, lifecycle expiry
//     and last-writer-wins replication.
//  11. Objects and entries are apart. Kitva names no object under <log>log/ for any log it writes, so a journal MAY
//     keep a log's entries there; an entry is reached only through Append, Read and Trim, and MUST NOT appear in a
//     List of a directory Kitva lists. A log's indexes are independent of other logs'.
//  12. Every call MUST be safe from many goroutines and processes at once.
type Journal interface {
	// Get returns an object and the tag Replace names.
	Get(ctx context.Context, key string) (data []byte, tag string, err error)
	// Create writes an object only if its key is absent.
	Create(ctx context.Context, key string, data []byte) (tag string, err error)
	// Replace writes an object only if it has the tag.
	Replace(ctx context.Context, key string, data []byte, tag string) (newTag string, err error)
	// List returns the keys of the objects under dir.
	List(ctx context.Context, dir string) ([]string, error)
	Delete(ctx context.Context, keys ...string) error

	// Append writes an entry of log only if its index is absent; indexes start at 1.
	Append(ctx context.Context, log string, index uint64, data []byte) error
	Read(ctx context.Context, log string, index uint64) ([]byte, error)
	Trim(ctx context.Context, log string, indexes ...uint64) error
}
