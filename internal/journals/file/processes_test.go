package file_test

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"

	"go.kitva.io/kitva/internal/journals/file"
	"go.kitva.io/kitva/journal"
)

// processIndexes are the indexes of the log that the processes call, of which they go on to the next ones with the time.
const processIndexes = 200

func bodyOf(id string) string {
	n := 0
	for _, c := range id {
		n = n*31 + int(c)
	}
	return id + " " + strings.Repeat(id, n&0xfff)
}

// caller calls the journal at KITVA_FILE_ROOT without end and says on its output what it is about to do and what came of
// it. A process that is killed in a call has only said the first.
func caller() error {
	root, log := os.Getenv("KITVA_FILE_ROOT"), "t/"
	if filepath.Base(root) == "t" {
		log = ""
	}
	j, err := file.New(root)
	if err != nil {
		return err
	}
	ctx := context.Background()
	for n := 0; ; n++ {
		id := fmt.Sprintf("%d.%d", os.Getpid(), n)
		index := uint64(time.Now().UnixMilli()/20%processIndexes) + 1 + rand.Uint64N(4)
		kind := "aaarrrrt"[rand.IntN(8)]
		fmt.Printf("call %s %c %d %d\n", id, kind, index, time.Now().UnixNano())
		value := "-"
		switch kind {
		case file.DoAppend:
			err = j.Append(ctx, log, index, []byte(bodyOf(id)))
		case file.DoTrim:
			err = j.Trim(ctx, log, index)
		case file.DoRead:
			var data []byte
			data, err = j.Read(ctx, log, index)
			if value, _, _ = strings.Cut(string(data), " "); err == nil && bodyOf(value) != string(data) {
				return fmt.Errorf("a read of %d answered %d bytes that nobody wrote", index, len(data))
			}
		}
		result := file.Done
		switch {
		case errors.Is(err, journal.ErrRefused):
			result = file.Refused
		case errors.Is(err, journal.ErrNotFound):
			result, value = file.Absent, "-"
		case errors.Is(err, syscall.ENOENT) && strings.Contains(err.Error(), "was not begun"):
			// A process that started emptied .tmp/ and with it what was staged there.
			continue
		case err != nil:
			return err
		}
		fmt.Printf("answer %s %c %s %d\n", id, result, value, time.Now().UnixNano())
	}
}

type processCalls struct {
	mu    sync.Mutex
	calls map[string]*porcupine.Operation
}

func (p *processCalls) heard(line string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	var id, value string
	var kind rune
	var index uint64
	var at int64
	if _, err := fmt.Sscanf(line, "call %s %c %d %d", &id, &kind, &index, &at); err == nil {
		p.calls[id] = &porcupine.Operation{Input: file.Operation{Kind: byte(kind), Index: index, Value: id}, Output: file.Outcome{Result: file.Unknown}, Call: at, Return: file.Never}
		return nil
	}
	if _, err := fmt.Sscanf(line, "answer %s %c %s %d", &id, &kind, &value, &at); err != nil {
		return fmt.Errorf("a process said %q", line)
	}
	p.calls[id].Output = file.Outcome{Result: byte(kind), Value: strings.Trim(value, "-")}
	p.calls[id].Return = at
	return nil
}

func TestProcessesOnOneLogStoppedAndKilledAnswerAsOne(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "t"), 0o755); err != nil {
		t.Fatal(err)
	}
	heard := &processCalls{calls: map[string]*porcupine.Operation{}}
	until := time.Now().Add(2 * time.Second)
	var wg sync.WaitGroup
	for _, at := range []string{root, filepath.Join(root, "t"), root} {
		wg.Go(func() {
			for time.Now().Before(until) {
				child := exec.Command(os.Args[0])
				child.Env = append(os.Environ(), "KITVA_FILE_CHILD=caller", "KITVA_FILE_ROOT="+at)
				child.Stderr = os.Stderr
				said, err := child.StdoutPipe()
				if err == nil {
					err = child.Start()
				}
				if err != nil {
					t.Error(err)
					return
				}
				listened := make(chan struct{})
				go func() {
					defer close(listened)
					for lines := bufio.NewScanner(said); lines.Scan(); {
						if err := heard.heard(lines.Text()); err != nil {
							t.Error(err)
						}
					}
				}()
				for range rand.IntN(4) {
					time.Sleep(time.Duration(rand.IntN(100)) * time.Millisecond)
					_ = child.Process.Signal(syscall.SIGSTOP)
					time.Sleep(time.Duration(rand.IntN(50)) * time.Millisecond)
					_ = child.Process.Signal(syscall.SIGCONT)
				}
				time.Sleep(time.Duration(rand.IntN(200)) * time.Millisecond)
				_ = child.Process.Kill()
				<-listened
				_ = child.Wait()
				if status := child.ProcessState.Sys().(syscall.WaitStatus); !status.Signaled() {
					t.Errorf("a process ended by itself: %v", child.ProcessState)
				}
			}
		})
	}
	wg.Wait()
	var history []porcupine.Operation
	answered := 0
	for _, o := range heard.calls {
		unknown := o.Output.(file.Outcome).Result == file.Unknown
		if !unknown {
			answered++
		}
		if !unknown || o.Input.(file.Operation).Kind != file.DoRead {
			history = append(history, *o)
		}
	}
	j := open(t, root)
	defer j.Close()
	for index := uint64(1); index < processIndexes+4; index++ {
		from := time.Now().UnixNano()
		data, err := j.Read(t.Context(), "t/", index)
		out := file.Outcome{Result: file.Absent}
		if err == nil {
			out.Result = file.Done
			out.Value, _, _ = strings.Cut(string(data), " ")
		} else if !errors.Is(err, journal.ErrNotFound) {
			t.Fatalf("at the end a read of %d answered %v", index, err)
		}
		history = append(history, porcupine.Operation{Input: file.Operation{Kind: file.DoRead, Index: index}, Output: out, Call: from, Return: time.Now().UnixNano()})
	}
	if wrong := file.NotLinearizable(history); wrong != "" {
		t.Error(wrong)
	}
	t.Logf("%d calls, %d of them answered", len(heard.calls), answered)
	if answered < 50 {
		t.Errorf("the processes answered %d calls", answered)
	}
}
