package file

import (
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/anishathalye/porcupine"
)

// Operation is a call at one index: a trim of many is one for each.
type Operation struct {
	Kind  byte
	Index uint64
	Value string
}

type Outcome struct {
	Result byte
	Value  string
}

const (
	DoAppend, DoRead, DoTrim = 'a', 'r', 't'

	Done, Refused, Absent, Unknown = 'k', 'r', 'n', 'u'

	// Never is when an operation returns whose outcome is not known, since it may land at any later time.
	Never = math.MaxInt64
)

var entryModel = (&porcupine.NondeterministicModel{
	Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
		parts := map[uint64][]porcupine.Operation{}
		for _, o := range history {
			index := o.Input.(Operation).Index
			parts[index] = append(parts[index], o)
		}
		var l [][]porcupine.Operation
		for _, part := range parts {
			l = append(l, part)
		}
		return l
	},
	Init: func() []any { return []any{""} },
	Step: func(state, input, output any) []any {
		held, in, out := state.(string), input.(Operation), output.(Outcome)
		is := func(ok bool, then ...any) []any {
			if ok {
				return then
			}
			return nil
		}
		switch {
		case in.Kind == DoRead && out.Result == Absent:
			return is(held == "", "")
		case in.Kind == DoRead:
			return is(held == out.Value && held != "", held)
		case in.Kind == DoAppend && out.Result == Refused:
			return is(held != "", held)
		case in.Kind == DoAppend && out.Result == Unknown && held != "":
			return []any{held}
		case in.Kind == DoAppend && out.Result == Unknown:
			return []any{"", in.Value}
		case in.Kind == DoAppend:
			return is(held == "", in.Value)
		case out.Result == Unknown:
			return []any{held, ""}
		}
		return []any{""}
	},
	DescribeOperation: func(input, output any) string {
		in, out := input.(Operation), output.(Outcome)
		return fmt.Sprintf("%c%d %s -> %c %s", in.Kind, in.Index, in.Value, out.Result, out.Value)
	},
}).ToModel()

func NotLinearizable(history []porcupine.Operation) string {
	var wrong []string
	for _, part := range entryModel.Partition(history) {
		if found := check(part); found != porcupine.Ok {
			wrong = append(wrong, fmt.Sprintf("%d (%s)", part[0].Input.(Operation).Index, found))
		}
	}
	if wrong == nil {
		return ""
	}
	return "the history is not linearizable at the indexes " + strings.Join(wrong, ", ")
}

// check looks for an order without the calls whose outcome is not known first, for each of them doubles the search. An
// order without one is an order with it too, as the last.
func check(part []porcupine.Operation) porcupine.CheckResult {
	read := map[string]bool{}
	for _, o := range part {
		read[o.Output.(Outcome).Value] = true
	}
	without := func(left func(Operation) bool) []porcupine.Operation {
		return slices.DeleteFunc(slices.Clone(part), func(o porcupine.Operation) bool {
			return o.Output.(Outcome).Result == Unknown && left(o.Input.(Operation))
		})
	}
	for _, some := range [][]porcupine.Operation{
		without(func(in Operation) bool { return in.Kind == DoTrim || !read[in.Value] }),
		without(func(in Operation) bool { return in.Kind == DoAppend && !read[in.Value] }),
	} {
		if porcupine.CheckOperationsTimeout(entryModel, some, time.Second) == porcupine.Ok {
			return porcupine.Ok
		}
	}
	return porcupine.CheckOperationsTimeout(entryModel, part, 10*time.Second)
}
