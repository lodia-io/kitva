package file

import (
	"cmp"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
)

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

func check(part []porcupine.Operation) porcupine.CheckResult {
	read := map[string]bool{}
	for _, o := range part {
		read[o.Output.(Outcome).Value] = true
	}
	var known, unread, trims []porcupine.Operation
	for _, o := range part {
		switch in := o.Input.(Operation); {
		case o.Output.(Outcome).Result != Unknown:
			known = append(known, o)
		case in.Kind == DoTrim:
			trims = append(trims, o)
		case read[in.Value]:
			known = append(known, o)
		default:
			unread = append(unread, o)
		}
	}
	slices.SortFunc(unread, func(a, b porcupine.Operation) int { return cmp.Compare(a.Call, b.Call) })
	for kept := range len(unread) + 1 {
		for _, trims := range [][]porcupine.Operation{nil, trims} {
			if porcupine.CheckOperationsTimeout(entryModel, slices.Concat(known, unread[:kept], trims), time.Second) == porcupine.Ok {
				return porcupine.Ok
			}
		}
	}
	return porcupine.CheckOperationsTimeout(entryModel, part, 10*time.Second)
}

func TestAHistoryThatOneUnreadAppendExplainsIsLinearizable(t *testing.T) {
	t.Parallel()
	var history []porcupine.Operation
	for _, o := range []struct {
		kind         byte
		value        string
		result       byte
		got          string
		call, answer int64
	}{
		{DoAppend, "3:", Unknown, "", 4, Never},
		{DoTrim, "", Unknown, "", 12, Never},
		{DoAppend, "16:", Unknown, "", 17, Never},
		{DoAppend, "20:", Unknown, "", 21, Never},
		{DoTrim, "", Unknown, "", 29, Never},
		{DoAppend, "27:", Unknown, "", 28, Never},
		{DoAppend, "23:", Refused, "", 24, 34},
		{DoAppend, "35:", Refused, "", 36, 37},
		{DoTrim, "", Done, "", 38, 41},
		{DoRead, "", Absent, "", 42, 43},
		{DoAppend, "44:", Done, "", 45, 46},
		{DoTrim, "", Done, "", 47, 50},
		{DoAppend, "48:", Unknown, "", 49, Never},
		{DoAppend, "51:", Unknown, "", 52, Never},
		{DoTrim, "", Unknown, "", 55, Never},
		{DoAppend, "56:", Unknown, "", 57, Never},
		{DoTrim, "", Unknown, "", 60, Never},
		{DoAppend, "62:", Unknown, "", 63, Never},
		{DoTrim, "", Unknown, "", 65, Never},
		{DoAppend, "69:", Unknown, "", 70, Never},
		{DoRead, "", Absent, "", 72, 73},
		{DoAppend, "74:", Unknown, "", 75, Never},
		{DoAppend, "76:", Refused, "", 77, 79},
		{DoAppend, "10:", Done, "", 11, 81},
		{DoTrim, "", Done, "", 9, 82},
		{DoRead, "", Done, "10:", 89, 90},
		{DoTrim, "", Done, "", 131, 132},
		{DoRead, "", Absent, "", 139, 140},
	} {
		history = append(history, porcupine.Operation{Input: Operation{o.kind, 2, o.value}, Output: Outcome{o.result, o.got}, Call: o.call, Return: o.answer})
	}
	if wrong := NotLinearizable(history); wrong != "" {
		t.Error(wrong)
	}
	noneLanded := slices.DeleteFunc(history, func(o porcupine.Operation) bool {
		return o.Input.(Operation).Kind == DoAppend && o.Output.(Outcome).Result == Unknown
	})
	if NotLinearizable(noneLanded) == "" {
		t.Error("appends were refused at an index that nothing held, and the history passed")
	}
}
