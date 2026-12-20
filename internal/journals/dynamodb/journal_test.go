package dynamodb

import (
	"bytes"
	"context"
	"encoding/pem"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	awsdynamodb "github.com/aws/aws-sdk-go-v2/service/dynamodb"

	"go.kitva.io/kitva/internal/journals/awsclient"
	"go.kitva.io/kitva/internal/journals/mem"
	"go.kitva.io/kitva/journal"
	"go.kitva.io/kitva/journal/journaltest"
)

func big(c byte) []byte { return bytes.Repeat([]byte{c}, itemMax+1) }

func notKnown(err error) bool {
	return err != nil && !errors.Is(err, journal.ErrRefused) && !errors.Is(err, journal.ErrNotFound)
}

func bodies(t *testing.T, bucket *mem.Journal) []string {
	t.Helper()
	keys, err := bucket.List(t.Context(), "large/")
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(keys)
	return keys
}

type kind struct {
	name    string
	key     func(i int) string
	write   func(ctx context.Context, j *Journal, i int, data []byte) (string, error)
	rewrite func(ctx context.Context, j *Journal, i int, tag string, data []byte) error
	remove  func(ctx context.Context, j *Journal, is ...int) error
	read    func(ctx context.Context, j *Journal, i int) ([]byte, error)
}

var kinds = []kind{
	{
		name: "objects",
		key:  func(i int) string { return fmt.Sprintf("/t/k%d", i) },
		write: func(ctx context.Context, j *Journal, i int, data []byte) (string, error) {
			return j.Create(ctx, fmt.Sprintf("t/k%d", i), data)
		},
		rewrite: func(ctx context.Context, j *Journal, i int, tag string, data []byte) error {
			_, err := j.Replace(ctx, fmt.Sprintf("t/k%d", i), data, tag)
			return err
		},
		remove: func(ctx context.Context, j *Journal, is ...int) error {
			keys := make([]string, len(is))
			for n, i := range is {
				keys[n] = fmt.Sprintf("t/k%d", i)
			}
			return j.Delete(ctx, keys...)
		},
		read: func(ctx context.Context, j *Journal, i int) ([]byte, error) {
			data, _, err := j.Get(ctx, fmt.Sprintf("t/k%d", i))
			return data, err
		},
	},
	{
		name: "entries",
		key:  func(i int) string { return fmt.Sprintf("/t/log/%020d-", i) },
		write: func(ctx context.Context, j *Journal, i int, data []byte) (string, error) {
			return "", j.Append(ctx, "t/", uint64(i), data)
		},
		rewrite: func(ctx context.Context, j *Journal, i int, _ string, data []byte) error {
			if err := j.Trim(ctx, "t/", uint64(i)); err != nil {
				return err
			}
			return j.Append(ctx, "t/", uint64(i), data)
		},
		remove: func(ctx context.Context, j *Journal, is ...int) error {
			indexes := make([]uint64, len(is))
			for n, i := range is {
				indexes[n] = uint64(i)
			}
			return j.Trim(ctx, "t/", indexes...)
		},
		read: func(ctx context.Context, j *Journal, i int) ([]byte, error) {
			return j.Read(ctx, "t/", uint64(i))
		},
	},
}

func TestNewRefusesATableWithoutABucket(t *testing.T) {
	if j, err := New(t.Context(), "kitva", "", "", "", nil); err == nil {
		t.Fatalf("New built %v", j)
	}
}

func TestAConditionThatDoesNotHoldIsRefusedAndLeavesNoBody(t *testing.T) {
	writes := []struct {
		name string
		do   func(ctx context.Context, j *Journal, data []byte) error
	}{
		{"a create of a key that exists", func(ctx context.Context, j *Journal, data []byte) error {
			_, err := j.Create(ctx, "t/a", data)
			return err
		}},
		{"a replace under another tag", func(ctx context.Context, j *Journal, data []byte) error {
			_, err := j.Replace(ctx, "t/a", data, "0")
			return err
		}},
		{"a replace of a missing key", func(ctx context.Context, j *Journal, data []byte) error {
			_, err := j.Replace(ctx, "t/missing", data, "0")
			return err
		}},
		{"an append at an index taken", func(ctx context.Context, j *Journal, data []byte) error {
			return j.Append(ctx, "t/", 1, data)
		}},
	}
	for _, w := range writes {
		for _, data := range [][]byte{[]byte("small"), big('b')} {
			t.Run(fmt.Sprintf("%s of %d bytes", w.name, len(data)), func(t *testing.T) {
				j, _, bucket := open(t)
				if _, err := j.Create(t.Context(), "t/a", []byte("a")); err != nil {
					t.Fatal(err)
				}
				if err := j.Append(t.Context(), "t/", 1, []byte("e")); err != nil {
					t.Fatal(err)
				}
				if err := w.do(t.Context(), j, data); !errors.Is(err, journal.ErrRefused) {
					t.Fatalf("answered %v, want ErrRefused", err)
				}
				if left := bodies(t, bucket); len(left) != 0 {
					t.Errorf("the bucket keeps %v", left)
				}
			})
		}
	}
}

func TestAnAnswerNotKnownIsNeitherRefusedNorNotFound(t *testing.T) {
	calls := []struct {
		name, op string
		adaptive bool
		do       func(ctx context.Context, j *Journal, tag string) error
	}{
		{"Get", "GetItem", false, func(ctx context.Context, j *Journal, _ string) error {
			_, _, err := j.Get(ctx, "t/k")
			return err
		}},
		{"Create", "PutItem", false, func(ctx context.Context, j *Journal, _ string) error {
			_, err := j.Create(ctx, "t/new", []byte("v"))
			return err
		}},
		{"Replace", "PutItem", false, func(ctx context.Context, j *Journal, tag string) error {
			_, err := j.Replace(ctx, "t/k", []byte("w"), tag)
			return err
		}},
		{"List", "Query", false, func(ctx context.Context, j *Journal, _ string) error {
			_, err := j.List(ctx, "t/")
			return err
		}},
		{"Delete", "DeleteItem", false, func(ctx context.Context, j *Journal, _ string) error {
			return j.Delete(ctx, "t/k")
		}},
		{"Append", "PutItem", false, func(ctx context.Context, j *Journal, _ string) error {
			return j.Append(ctx, "t/", 2, []byte("e"))
		}},
		{"Read", "GetItem", false, func(ctx context.Context, j *Journal, _ string) error {
			_, err := j.Read(ctx, "t/", 1)
			return err
		}},
		{"Trim", "DeleteItem", true, func(ctx context.Context, j *Journal, _ string) error {
			return j.Trim(ctx, "t/", 1)
		}},
	}
	faults := []struct {
		name     string
		fault    fault
		throttle bool
		attempts int
	}{
		{"a transaction conflict", fault{typ: "TransactionConflictException"}, false, 1},
		{"a missing table", fault{typ: "ResourceNotFoundException"}, false, 1},
		{"a throttle", fault{typ: "ProvisionedThroughputExceededException"}, true, 10},
		{"a dropped answer", fault{drop: true}, false, 1},
	}
	for _, ft := range faults {
		for _, c := range calls {
			if ft.throttle && c.adaptive {
				continue
			}
			t.Run(ft.name+" of "+c.name, func(t *testing.T) {
				j, f, _ := open(t)
				tag, err := j.Create(t.Context(), "t/k", []byte("v"))
				if err != nil {
					t.Fatal(err)
				}
				if err := j.Append(t.Context(), "t/", 1, []byte("e")); err != nil {
					t.Fatal(err)
				}
				f.setFault(func(string, string) fault { return ft.fault })
				before := f.count(c.op)
				if err := c.do(t.Context(), j, tag); !notKnown(err) {
					t.Errorf("answered %v, want an answer not known", err)
				}
				if n := f.count(c.op) - before; n != ft.attempts {
					t.Errorf("%s sent %d times, want %d", c.op, n, ft.attempts)
				}
			})
		}
	}
}

func TestAWriteThatLandedWithItsAnswerLostIsRefusedWhenSentAgainAndSettledByReading(t *testing.T) {
	writes := []struct {
		name string
		do   func(ctx context.Context, j *Journal, tag string, data []byte) error
		read func(ctx context.Context, j *Journal) ([]byte, error)
	}{
		{"a create", func(ctx context.Context, j *Journal, _ string, data []byte) error {
			_, err := j.Create(ctx, "t/new", data)
			return err
		}, func(ctx context.Context, j *Journal) ([]byte, error) {
			data, _, err := j.Get(ctx, "t/new")
			return data, err
		}},
		{"a replace", func(ctx context.Context, j *Journal, tag string, data []byte) error {
			_, err := j.Replace(ctx, "t/k", data, tag)
			return err
		}, func(ctx context.Context, j *Journal) ([]byte, error) {
			data, _, err := j.Get(ctx, "t/k")
			return data, err
		}},
		{"an append", func(ctx context.Context, j *Journal, _ string, data []byte) error {
			return j.Append(ctx, "t/", 1, data)
		}, func(ctx context.Context, j *Journal) ([]byte, error) {
			return j.Read(ctx, "t/", 1)
		}},
	}
	for _, w := range writes {
		for _, data := range [][]byte{[]byte("small"), big('b')} {
			t.Run(fmt.Sprintf("%s of %d bytes", w.name, len(data)), func(t *testing.T) {
				j, f, bucket := open(t)
				tag, err := j.Create(t.Context(), "t/k", []byte("v"))
				if err != nil {
					t.Fatal(err)
				}
				var dropped atomic.Bool
				f.setFault(func(op, _ string) fault { return fault{drop: op == "PutItem" && dropped.CompareAndSwap(false, true)} })
				if err := w.do(t.Context(), j, tag, data); !notKnown(err) {
					t.Fatalf("the first attempt answered %v, want an answer not known", err)
				}
				if err := w.do(t.Context(), j, tag, data); !errors.Is(err, journal.ErrRefused) {
					t.Fatalf("the second attempt answered %v, want ErrRefused", err)
				}
				got, err := w.read(t.Context(), j)
				if err != nil || !bytes.Equal(got, data) {
					t.Fatalf("the settling read found %d bytes, %v", len(got), err)
				}
				want := 0
				if len(data) > itemMax {
					want = 1
				}
				if left := bodies(t, bucket); len(left) != want {
					t.Errorf("the bucket keeps %v, want %d bodies", left, want)
				}
			})
		}
	}
}

func TestABodyFoundGoneSendsTheReadBackToItsItem(t *testing.T) {
	cases := []struct {
		name  string
		meet  func(ctx context.Context, j *Journal, k kind, bucket *mem.Journal, tag, body string) error
		check func(t *testing.T, data []byte, err error)
	}{
		{"the item gone is not found", func(ctx context.Context, j *Journal, k kind, _ *mem.Journal, _, _ string) error {
			return k.remove(ctx, j, 1)
		}, func(t *testing.T, _ []byte, err error) {
			if !errors.Is(err, journal.ErrNotFound) {
				t.Errorf("answered %v, want ErrNotFound", err)
			}
		}},
		{"another tag is read again", func(ctx context.Context, j *Journal, k kind, _ *mem.Journal, tag, _ string) error {
			return k.rewrite(ctx, j, 1, tag, big('c'))
		}, func(t *testing.T, data []byte, err error) {
			if err != nil || !bytes.Equal(data, big('c')) {
				t.Errorf("read %d bytes, %v, want the second write's", len(data), err)
			}
		}},
		{"the same tag is not known", func(ctx context.Context, _ *Journal, _ kind, bucket *mem.Journal, _, body string) error {
			return bucket.Delete(ctx, body)
		}, func(t *testing.T, _ []byte, err error) {
			if !notKnown(err) {
				t.Errorf("answered %v, want an answer not known", err)
			}
		}},
	}
	for _, k := range kinds {
		for _, c := range cases {
			t.Run(k.name+": "+c.name, func(t *testing.T) {
				j, _, bucket := open(t)
				tag, err := k.write(t.Context(), j, 1, big('b'))
				if err != nil {
					t.Fatal(err)
				}
				met := false
				bucket.Before = func(call mem.Call) error {
					if call.Op != "get" || met {
						return nil
					}
					met = true
					return c.meet(t.Context(), j, k, bucket, tag, call.Keys[0])
				}
				data, err := k.read(t.Context(), j, 1)
				if !met {
					t.Fatal("the read never reached the bucket")
				}
				c.check(t, data, err)
			})
		}
	}
}

func TestABodyWhoseDeleteFailsOnceIsDeletedOnAnotherTry(t *testing.T) {
	for _, k := range kinds {
		t.Run(k.name, func(t *testing.T) {
			j, _, bucket := open(t)
			if _, err := k.write(t.Context(), j, 1, big('b')); err != nil {
				t.Fatal(err)
			}
			var failed atomic.Int32
			bucket.Before = func(call mem.Call) error {
				if call.Op == "delete" && failed.Add(1) == 1 {
					return errors.New("the bucket is down")
				}
				return nil
			}
			if err := k.remove(t.Context(), j, 1); err != nil {
				t.Fatal(err)
			}
			if left := bodies(t, bucket); len(left) != 0 {
				t.Errorf("the bucket keeps %v", left)
			}
			if _, err := k.read(t.Context(), j, 1); !errors.Is(err, journal.ErrNotFound) {
				t.Errorf("a read after the delete answered %v", err)
			}
		})
	}
}

func TestBodiesWhoseDeletesFailForGoodAreLeftAndEachNamed(t *testing.T) {
	for _, k := range kinds {
		t.Run(k.name, func(t *testing.T) {
			j, _, bucket := open(t)
			for i := 1; i <= 2; i++ {
				if _, err := k.write(t.Context(), j, i, big('b')); err != nil {
					t.Fatal(err)
				}
			}
			written := bodies(t, bucket)
			bucket.Before = func(call mem.Call) error {
				if call.Op == "delete" {
					return errors.New("the bucket is down")
				}
				return nil
			}
			err := k.remove(t.Context(), j, 1, 2)
			for _, body := range written {
				if err == nil || !strings.Contains(err.Error(), body) {
					t.Errorf("answered %v, want an error that names %s", err, body)
				}
			}
			if left := bodies(t, bucket); !slices.Equal(left, written) {
				t.Errorf("the bucket keeps %v, want %v", left, written)
			}
			for i := 1; i <= 2; i++ {
				if _, err := k.read(t.Context(), j, i); !errors.Is(err, journal.ErrNotFound) {
					t.Errorf("a read of %d after the delete answered %v", i, err)
				}
			}
		})
	}
}

type muteOnce struct {
	journal.Journal
	cancel  context.CancelFunc
	deletes atomic.Int32
}

func (m *muteOnce) Delete(ctx context.Context, keys ...string) error {
	m.cancel()
	if m.deletes.Add(1) == 1 {
		<-ctx.Done()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return m.Journal.Delete(ctx, keys...)
}

func TestADeleteOfABodyOutlivesItsCallAndGivesUpOnABucketThatNeverAnswers(t *testing.T) {
	var calls sync.WaitGroup
	for _, c := range []struct {
		name  string
		do    func(ctx context.Context, j *Journal, tag string) error
		want  error
		after int
	}{
		{"a create refused", func(ctx context.Context, j *Journal, _ string) error {
			_, err := j.Create(ctx, "t/k", big('c'))
			return err
		}, journal.ErrRefused, 2},
		{"a replace", func(ctx context.Context, j *Journal, tag string) error {
			_, err := j.Replace(ctx, "t/k", []byte("small"), tag)
			return err
		}, nil, 1},
		{"a delete, which tries again", func(ctx context.Context, j *Journal, _ string) error { return j.Delete(ctx, "t/k") }, nil, 0},
	} {
		j, _, bucket := open(t)
		tag, err := j.Create(t.Context(), "t/k", big('b'))
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		j.large = &muteOnce{Journal: bucket, cancel: cancel}
		calls.Go(func() {
			answered := make(chan error, 1)
			go func() { answered <- c.do(ctx, j, tag) }()
			select {
			case err := <-answered:
				if !errors.Is(err, c.want) {
					t.Errorf("%s answered %v, want %v", c.name, err, c.want)
				}
			case <-time.After(10 * time.Second):
				t.Errorf("%s is not back after 10 s", c.name)
				return
			}
			if left := bodies(t, bucket); len(left) != c.after {
				t.Errorf("%s left %v in the bucket, want %d bodies", c.name, left, c.after)
			}
		})
	}
	calls.Wait()
}

func TestADeleteItemThatFailsLeavesNoBodyOfTheItemsDeletedBesideIt(t *testing.T) {
	for _, k := range kinds {
		t.Run(k.name, func(t *testing.T) {
			j, f, bucket := open(t)
			var second []string
			for i := 1; i <= 3; i++ {
				before := bodies(t, bucket)
				if _, err := k.write(t.Context(), j, i, big(byte('a'+i))); err != nil {
					t.Fatal(err)
				}
				if i == 2 {
					second = slices.DeleteFunc(bodies(t, bucket), func(body string) bool { return slices.Contains(before, body) })
				}
			}
			f.setFault(func(op, key string) fault {
				if op == "DeleteItem" && key == k.key(2) {
					return fault{typ: "InternalServerError"}
				}
				return fault{}
			})
			if err := k.remove(t.Context(), j, 1, 2, 3); err == nil {
				t.Error("the delete answered nil")
			}
			if left := bodies(t, bucket); !slices.Equal(left, second) {
				t.Errorf("the bucket keeps %v, want only the second item's body %v", left, second)
			}
			f.setFault(nil)
			for i := 1; i <= 3; i++ {
				data, err := k.read(t.Context(), j, i)
				if i == 2 && (err != nil || !bytes.Equal(data, big('c'))) {
					t.Errorf("the item whose delete failed reads %d bytes, %v", len(data), err)
				}
				if i != 2 && !errors.Is(err, journal.ErrNotFound) {
					t.Errorf("item %d reads %v after its delete", i, err)
				}
			}
		})
	}
}

func TestABodyWhoseCreateTheBucketRefusesIsNotKnown(t *testing.T) {
	writes := []struct {
		name string
		do   func(ctx context.Context, j *Journal, tag string) error
	}{
		{"Create", func(ctx context.Context, j *Journal, _ string) error {
			_, err := j.Create(ctx, "t/new", big('b'))
			return err
		}},
		{"Replace", func(ctx context.Context, j *Journal, tag string) error {
			_, err := j.Replace(ctx, "t/k", big('b'), tag)
			return err
		}},
		{"Append", func(ctx context.Context, j *Journal, _ string) error {
			return j.Append(ctx, "t/", 1, big('b'))
		}},
	}
	for _, w := range writes {
		t.Run(w.name, func(t *testing.T) {
			j, f, bucket := open(t)
			tag, err := j.Create(t.Context(), "t/k", []byte("small"))
			if err != nil {
				t.Fatal(err)
			}
			bucket.Before = func(call mem.Call) error {
				if call.Op == "create" {
					return journal.ErrRefused
				}
				return nil
			}
			puts := f.count("PutItem")
			if err := w.do(t.Context(), j, tag); !notKnown(err) {
				t.Errorf("answered %v, want an answer not known", err)
			}
			if n := f.count("PutItem") - puts; n != 0 {
				t.Errorf("%d items written for a body the bucket refused", n)
			}
		})
	}
}

func TestABodyTheBucketCannotGiveIsNotKnown(t *testing.T) {
	for _, k := range kinds {
		t.Run(k.name, func(t *testing.T) {
			j, _, bucket := open(t)
			if _, err := k.write(t.Context(), j, 1, big('b')); err != nil {
				t.Fatal(err)
			}
			bucket.Before = func(call mem.Call) error {
				if call.Op == "get" {
					return errors.New("the bucket answered 503")
				}
				return nil
			}
			if _, err := k.read(t.Context(), j, 1); !notKnown(err) {
				t.Errorf("a read whose body the bucket could not give answered %v, want not known", err)
			}
		})
	}
}

func TestABodyWhoseCreateIsNotKnownWritesNoItem(t *testing.T) {
	for _, k := range kinds {
		t.Run(k.name, func(t *testing.T) {
			j, f, bucket := open(t)
			bucket.Before = func(call mem.Call) error {
				if call.Op == "create" {
					return errors.New("the bucket answered 503")
				}
				return nil
			}
			puts := f.count("PutItem")
			if _, err := k.write(t.Context(), j, 1, big('b')); !notKnown(err) {
				t.Errorf("a write whose body the bucket may not hold answered %v, want not known", err)
			}
			if n := f.count("PutItem") - puts; n != 0 {
				t.Errorf("%d items written for a body the bucket may not hold", n)
			}
		})
	}
}

func TestAnEntryAndAnObjectOfTheSameNameNeverMeet(t *testing.T) {
	j, _, _ := open(t)
	ctx := t.Context()
	name := fmt.Sprintf("t/log/%020d", 1)
	if err := j.Append(ctx, "t/", 1, []byte("entry")); err != nil {
		t.Fatal(err)
	}
	if _, err := j.Create(ctx, name, []byte("object")); err != nil {
		t.Fatal(err)
	}
	if data, err := j.Read(ctx, "t/", 1); err != nil || string(data) != "entry" {
		t.Errorf("Read found %q, %v", data, err)
	}
	if data, _, err := j.Get(ctx, name); err != nil || string(data) != "object" {
		t.Errorf("Get found %q, %v", data, err)
	}
	if err := j.Trim(ctx, "t/", 1); err != nil {
		t.Fatal(err)
	}
	if data, _, err := j.Get(ctx, name); err != nil || string(data) != "object" {
		t.Errorf("after the trim Get found %q, %v", data, err)
	}
	if err := j.Append(ctx, "t/", 1, []byte("entry")); err != nil {
		t.Fatal(err)
	}
	if err := j.Delete(ctx, name); err != nil {
		t.Fatal(err)
	}
	if data, err := j.Read(ctx, "t/", 1); err != nil || string(data) != "entry" {
		t.Errorf("after the delete Read found %q, %v", data, err)
	}
}

func TestAListHoldsTheObjectsOfEveryPageAndNoEntry(t *testing.T) {
	j, f, _ := open(t)
	ctx := t.Context()
	for i := uint64(1); i <= 2; i++ {
		if err := j.Append(ctx, "t/", i, []byte("entry")); err != nil {
			t.Fatal(err)
		}
	}
	var want []string
	for i := range 2*f.page + 1 {
		want = append(want, fmt.Sprintf("t/k%d", i))
		if _, err := j.Create(ctx, want[i], []byte("object")); err != nil {
			t.Fatal(err)
		}
	}
	if keys, err := j.List(ctx, "t/log/"); err != nil || len(keys) != 0 {
		t.Errorf("List of t/log/: %v, %v", keys, err)
	}
	queries := f.count("Query")
	if keys, err := j.List(ctx, "t/"); err != nil || !slices.Equal(keys, want) {
		t.Errorf("List of t/: %v, %v, want %v", keys, err, want)
	}
	if n := f.count("Query") - queries; n != 3 {
		t.Errorf("List of t/ read %d pages, want 3", n)
	}
}

func TestAValueOfItemMaxUnderTheLongestKeyIsAnItemAndOneByteMoreIsABody(t *testing.T) {
	j, _, bucket := open(t)
	ctx := t.Context()
	key := strings.Repeat("d", 2048-2) + "/" + strings.Repeat("n", 1024)
	small := bytes.Repeat([]byte("s"), itemMax)
	tag, err := j.Create(ctx, key, small)
	if err != nil {
		t.Fatal(err)
	}
	if left := bodies(t, bucket); len(left) != 0 {
		t.Errorf("a value of itemMax left %v in the bucket, want it in the item", left)
	}
	if data, _, err := j.Get(ctx, key); err != nil || !bytes.Equal(data, small) {
		t.Errorf("Get found %d bytes, %v", len(data), err)
	}
	large := bytes.Repeat([]byte("l"), itemMax+1)
	if _, err := j.Replace(ctx, key, large, tag); err != nil {
		t.Fatal(err)
	}
	if left := bodies(t, bucket); len(left) != 1 {
		t.Errorf("a value of itemMax and a byte left %v in the bucket, want one body", left)
	}
	if data, _, err := j.Get(ctx, key); err != nil || !bytes.Equal(data, large) {
		t.Errorf("Get found %d bytes, %v", len(data), err)
	}
}

func TestTheKitPassesOnTwoClientsOfTheFakeAndLeavesTheTableEmpty(t *testing.T) {
	a, f, bucket := open(t)
	clients := []journal.Journal{a, f.journal(t, bucket)}
	journaltest.Run(t, func() journal.Journal {
		j := clients[0]
		clients = clients[1:]
		return j
	})
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.items) != 0 {
		t.Errorf("the kit left %d items in the table", len(f.items))
	}
}

func TestTrimsGoFourInFlight(t *testing.T) {
	j, f, _ := open(t)
	indexes := make([]uint64, 12)
	for i := range indexes {
		indexes[i] = uint64(i + 1)
		if err := j.Append(t.Context(), "t/", indexes[i], []byte("entry")); err != nil {
			t.Fatal(err)
		}
	}
	var (
		mu             sync.Mutex
		inFlight, most int
		once           sync.Once
	)
	four := make(chan struct{})
	f.setFault(func(op, _ string) fault {
		if op != "DeleteItem" {
			return fault{}
		}
		mu.Lock()
		inFlight++
		most = max(most, inFlight)
		if inFlight == 4 {
			once.Do(func() { close(four) })
		}
		mu.Unlock()
		select {
		case <-four:
		case <-time.After(time.Second):
		}
		time.Sleep(50 * time.Millisecond)
		mu.Lock()
		inFlight--
		mu.Unlock()
		return fault{}
	})
	if err := j.Trim(t.Context(), "t/", indexes...); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if most != 4 {
		t.Errorf("%d trims in flight at most, want 4", most)
	}
}

func TestAThrottledTrimWaitsForTheAdaptiveModeBeforeItIsSentAgain(t *testing.T) {
	j, f, _ := open(t)
	if err := j.Append(t.Context(), "t/", 1, []byte("entry")); err != nil {
		t.Fatal(err)
	}
	var (
		mu   sync.Mutex
		sent []time.Time
	)
	f.setFault(func(op, _ string) fault {
		if op != "DeleteItem" {
			return fault{}
		}
		mu.Lock()
		defer mu.Unlock()
		sent = append(sent, time.Now())
		if len(sent) == 1 {
			return fault{typ: "ProvisionedThroughputExceededException"}
		}
		return fault{}
	})
	if err := j.Trim(t.Context(), "t/", 1); err != nil {
		t.Fatal(err)
	}
	if _, err := j.Read(t.Context(), "t/", 1); !errors.Is(err, journal.ErrNotFound) {
		t.Errorf("a read after the trim answered %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(sent) != 2 || sent[1].Sub(sent[0]) < 500*time.Millisecond {
		t.Errorf("the trim was sent at %v, want twice, the second at least 500ms after the throttle", sent)
	}
}

func TestNewTakesTheRegionAndTheEndpointItIsGiven(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "key")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")
	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("AWS_PROFILE", "")
	t.Setenv("AWS_CONFIG_FILE", "/nonexistent")
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", "/nonexistent")
	j, err := New(t.Context(), "kitva", "http://127.0.0.1:1", "eu-north-1", "", mem.New())
	if err != nil {
		t.Fatal(err)
	}
	for name, c := range map[string]*awsdynamodb.Client{"the client": j.client, "the client of the trims": j.trims} {
		if o := c.Options(); o.Region != "eu-north-1" || o.BaseEndpoint == nil || *o.BaseEndpoint != "http://127.0.0.1:1" {
			t.Errorf("%s: region %q, endpoint %v", name, o.Region, o.BaseEndpoint)
		}
	}
	j, err = New(t.Context(), "kitva", "", "", "", mem.New())
	if err != nil {
		t.Fatal(err)
	}
	for name, c := range map[string]*awsdynamodb.Client{"the client": j.client, "the client of the trims": j.trims} {
		if o := c.Options(); o.Region != "us-east-1" || o.BaseEndpoint != nil {
			t.Errorf("%s: region %q, endpoint %v, want the environment's region and AWS's endpoint", name, o.Region, o.BaseEndpoint)
		}
	}
}

func TestBothClientsSendTheirRequestsThroughAwsclients(t *testing.T) {
	want := awsclient.New(awshttp.NewBuildableClient())
	j, _, _ := open(t)
	for name, c := range map[string]*awsdynamodb.Client{"the client": j.client, "the client of the trims": j.trims} {
		if sends, ok := c.Options().HTTPClient.(awsclient.Plain); !ok || reflect.TypeOf(sends.Next) != reflect.TypeOf(want.Next) {
			t.Errorf("%s sends through %T", name, sends.Next)
		}
	}
}

func TestATableThatOffersHTTP2IsSpokenToInHTTP1UnderTheEnvironmentsCABundle(t *testing.T) {
	_, f, bucket := open(t)
	protos := map[string]string{}
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		protos[strings.TrimPrefix(r.Header.Get("X-Amz-Target"), "DynamoDB_20120810.")] = r.Proto
		f.ServeHTTP(w, r)
	}))
	srv.EnableHTTP2 = true
	srv.StartTLS()
	defer srv.Close()
	ca := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AWS_CA_BUNDLE", ca)
	j, err := New(t.Context(), "kitva", srv.URL, "", "", bucket)
	if err != nil {
		t.Fatal(err)
	}
	if err := j.Append(t.Context(), "t/", 1, []byte("entry")); err != nil {
		t.Fatal(err)
	}
	if err := j.Trim(t.Context(), "t/", 1); err != nil {
		t.Fatal(err)
	}
	if want := map[string]string{"PutItem": "HTTP/1.1", "DeleteItem": "HTTP/1.1"}; !maps.Equal(protos, want) {
		t.Errorf("the table was spoken to in %v, want %v", protos, want)
	}
}
