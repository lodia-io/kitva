---
paths:
  - "journal/**"
  - "internal/journals/**"
---

# Journals

The contract, the URLs, the provider's wire and the kit are in [docs/decisions/journals.md](../../docs/decisions/journals.md); a change to any of them changes that file in the same commit.

- A journal maps its store's answers by call, status and code, never by class: `ErrRefused` only when the store evaluated the call's condition, `ErrNotFound` only when it said that the key or index is absent, and every other answer is not known.
- A tag is never empty; a store that answers a write or a read without one answers not known.
- A journal built in takes a case in `journals.Open` and a row in the table of `docs/decisions/journals.md`, and passes `journaltest.Run` in its own tests, with a fake of its store for rule 2 and rule 10, which the kit cannot cause.
- A journal states its failure domain, and its store's identity names everything that decides where the data lives.
- A change to `proto/kitva/journal/v1` is followed by `make generate`, and a field a provider in another language must see goes in the first message of its call.
- A check added to the kit comes with a row in `journal/journaltest/journaltest_test.go` that breaks a journal in the way the check finds, and a check removed takes its rows with it.
