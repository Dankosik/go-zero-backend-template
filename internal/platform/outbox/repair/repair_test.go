package repair_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"maps"
	"slices"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"example.com/backend/internal/platform/event"
	outbox "example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/outbox/repair"
)

type fakeJS struct {
	jetstream.JetStream
	stream    jetstream.Stream
	streamErr error
	gotStream string
}

func (f *fakeJS) Stream(_ context.Context, name string) (jetstream.Stream, error) {
	f.gotStream = name
	if f.streamErr != nil {
		return nil, f.streamErr
	}
	return f.stream, nil
}

type fakeStream struct {
	jetstream.Stream
	cached   *jetstream.StreamInfo
	after    *jetstream.StreamInfo
	nilAfter bool
	infoErr  error
	msgs     map[uint64]*jetstream.RawStreamMsg
	getErr   map[uint64]error
}

func (s *fakeStream) CachedInfo() *jetstream.StreamInfo { return s.cached }

func (s *fakeStream) Info(context.Context, ...jetstream.StreamInfoOpt) (*jetstream.StreamInfo, error) {
	if s.infoErr != nil {
		return nil, s.infoErr
	}
	if s.nilAfter {
		return nil, nil
	}
	if s.after != nil {
		return s.after, nil
	}
	return s.cached, nil
}

func (s *fakeStream) GetMsg(_ context.Context, seq uint64, _ ...jetstream.GetMsgOpt) (*jetstream.RawStreamMsg, error) {
	if err := s.getErr[seq]; err != nil {
		return nil, err
	}
	msg, ok := s.msgs[seq]
	if !ok {
		return nil, jetstream.ErrMsgNotFound
	}
	return msg, nil
}

type stubTx struct {
	pgx.Tx
	row pgx.Row
}

func (t stubTx) QueryRow(context.Context, string, ...any) pgx.Row { return t.row }

type stubRow struct {
	state     string
	attempt   int
	confirmed bool
	args      []byte
	err       error
}

func (r stubRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	state, ok0 := dest[0].(*string)
	attempt, ok1 := dest[1].(*int)
	confirmed, ok2 := dest[2].(*bool)
	args, ok3 := dest[3].(*[]byte)
	if !ok0 || !ok1 || !ok2 || !ok3 {
		return errors.New("unexpected scan destinations")
	}
	*state = r.state
	*attempt = r.attempt
	*confirmed = r.confirmed
	*args = r.args
	return nil
}

func newPublication(t *testing.T, revision int64, data []byte) (outbox.PublishEventV1, event.Message) {
	t.Helper()
	binding := event.Binding{
		Subject: "orders.drafted.v1",
		Source:  "/orders",
		Type:    "orders.drafted.v1",
		Schema:  "urn:orders:drafted:v1",
	}
	msg, err := binding.Encode(uuid.NewV7().String(), "orders/1", revision, time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC), data)
	if err != nil {
		t.Fatal(err)
	}
	pub, err := outbox.New("ORDERS", msg)
	if err != nil {
		t.Fatal(err)
	}
	return pub, msg
}

func rawMsg(seq uint64, msg event.Message) *jetstream.RawStreamMsg {
	header := make(nats.Header, len(msg.Header))
	for k, v := range msg.Header {
		header[k] = slices.Clone(v)
	}
	return &jetstream.RawStreamMsg{
		Subject:  msg.Subject,
		Sequence: seq,
		Header:   header,
		Data:     slices.Clone(msg.Data),
	}
}

func streamInfo(created time.Time, first, last uint64) *jetstream.StreamInfo {
	return &jetstream.StreamInfo{
		Created: created,
		State:   jetstream.StreamState{FirstSeq: first, LastSeq: last},
	}
}

func lockCase(t *testing.T, state string, attempt int, confirmed bool, pub outbox.PublishEventV1) repair.Case {
	t.Helper()
	args, err := json.Marshal(pub)
	if err != nil {
		t.Fatal(err)
	}
	c, err := repair.Lock(t.Context(), stubTx{row: stubRow{
		state: state, attempt: attempt, confirmed: confirmed, args: args,
	}}, 42)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestInspectAcceptedAndAbsent(t *testing.T) {
	created := time.Date(2026, 4, 1, 10, 0, 0, 0, time.UTC)
	pub, msg := newPublication(t, 1, []byte("payload-v1"))
	_, unrelated1 := newPublication(t, 1, []byte("other-1"))
	_, unrelated2 := newPublication(t, 1, []byte("other-2"))

	t.Run("accepted_among_unrelated_with_traceparent", func(t *testing.T) {
		matched := rawMsg(2, msg)
		matched.Header["traceparent"] = []string{"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"}
		js := &fakeJS{stream: &fakeStream{
			cached: streamInfo(created, 1, 3),
			msgs: map[uint64]*jetstream.RawStreamMsg{
				1: rawMsg(1, unrelated1),
				2: matched,
				3: rawMsg(3, unrelated2),
			},
		}}
		ev, err := repair.Inspect(t.Context(), js, pub)
		if err != nil {
			t.Fatalf("Inspect failed: %v", err)
		}
		if js.gotStream != pub.Destination {
			t.Fatalf("stream lookup = %q, want %q", js.gotStream, pub.Destination)
		}
		if !ev.Created.Equal(created) || ev.First != 1 || ev.Last != 3 || ev.Accepted != 2 {
			t.Fatalf("unexpected evidence: %+v", ev)
		}
		c := lockCase(t, "discarded", 3, false, pub)
		if !c.Matches(ev) {
			t.Fatal("case did not match verified evidence")
		}
		if err := c.Retry(t.Context(), nil, ev); !errors.Is(err, repair.ErrIneligible) {
			t.Fatalf("Retry on accepted evidence = %v, want ErrIneligible", err)
		}
	})

	t.Run("absent_on_populated_stream", func(t *testing.T) {
		js := &fakeJS{stream: &fakeStream{
			cached: streamInfo(created, 1, 2),
			msgs: map[uint64]*jetstream.RawStreamMsg{
				1: rawMsg(1, unrelated1),
				2: rawMsg(2, unrelated2),
			},
		}}
		ev, err := repair.Inspect(t.Context(), js, pub)
		if err != nil {
			t.Fatalf("Inspect failed: %v", err)
		}
		if !ev.Created.Equal(created) || ev.First != 1 || ev.Last != 2 || ev.Accepted != 0 {
			t.Fatalf("unexpected evidence: %+v", ev)
		}
		pubWithTrace := pub
		pubWithTrace.ApprovedTraceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
		if !lockCase(t, "discarded", 2, false, pubWithTrace).Matches(ev) {
			t.Fatal("binding should ignore ApprovedTraceparent differences")
		}
	})

	t.Run("empty_stream", func(t *testing.T) {
		js := &fakeJS{stream: &fakeStream{cached: streamInfo(created, 0, 0)}}
		ev, err := repair.Inspect(t.Context(), js, pub)
		if err != nil {
			t.Fatalf("Inspect on empty stream failed: %v", err)
		}
		if !ev.Created.Equal(created) || ev.First != 0 || ev.Last != 0 || ev.Accepted != 0 {
			t.Fatalf("unexpected empty-stream evidence: %+v", ev)
		}
		if !lockCase(t, "cancelled", 1, false, pub).Matches(ev) {
			t.Fatal("case did not match empty-stream evidence")
		}
	})

	t.Run("non_ascii_folded_nats_msg_id_header_ignored_as_unrelated", func(t *testing.T) {
		unrelated := rawMsg(1, unrelated1)
		unrelated.Header["Nat\u017f-Msg-Id"] = []string{pub.EventID}
		js := &fakeJS{stream: &fakeStream{
			cached: streamInfo(created, 1, 1),
			msgs:   map[uint64]*jetstream.RawStreamMsg{1: unrelated},
		}}
		ev, err := repair.Inspect(t.Context(), js, pub)
		if err != nil {
			t.Fatalf("Inspect with non-ASCII folded header failed: %v", err)
		}
		if ev.Accepted != 0 {
			t.Fatalf("Accepted = %d, want 0", ev.Accepted)
		}
	})
}

func TestInspectRejectsHistoryMismatch(t *testing.T) {
	created := time.Date(2026, 4, 1, 10, 0, 0, 0, time.UTC)

	t.Run("invalid_publication", func(t *testing.T) {
		js := &fakeJS{}
		if _, err := repair.Inspect(t.Context(), js, outbox.PublishEventV1{}); !errors.Is(err, outbox.ErrInvalid) || errors.Is(err, repair.ErrHistory) {
			t.Fatalf("invalid publication = %v, want outbox.ErrInvalid", err)
		}
		if js.gotStream != "" {
			t.Fatalf("invalid publication queried stream %q", js.gotStream)
		}
	})

	pubRev1, msgRev1 := newPublication(t, 1, []byte("same-bytes"))
	pubRev0, msgRev0 := newPublication(t, 0, []byte("same-bytes"))

	t.Run("nil_jetstream", func(t *testing.T) {
		if _, err := repair.Inspect(t.Context(), nil, pubRev1); !errors.Is(err, repair.ErrHistory) {
			t.Fatalf("nil js = %v, want ErrHistory", err)
		}
	})

	for _, tc := range []struct {
		name string
		pub  outbox.PublishEventV1
		js   func() *fakeJS
	}{
		{
			name: "stream_lookup_error",
			pub:  pubRev1,
			js:   func() *fakeJS { return &fakeJS{streamErr: jetstream.ErrStreamNotFound} },
		},
		{
			name: "nil_cached_info",
			pub:  pubRev1,
			js:   func() *fakeJS { return &fakeJS{stream: &fakeStream{cached: nil}} },
		},
		{
			name: "zero_created_time",
			pub:  pubRev1,
			js:   func() *fakeJS { return &fakeJS{stream: &fakeStream{cached: streamInfo(time.Time{}, 0, 0)}} },
		},
		{
			name: "zero_first_seq_with_nonzero_last_seq",
			pub:  pubRev1,
			js:   func() *fakeJS { return &fakeJS{stream: &fakeStream{cached: streamInfo(created, 0, 1)}} },
		},
		{
			name: "cached_info_lost_messages",
			pub:  pubRev1,
			js: func() *fakeJS {
				info := streamInfo(created, 1, 1)
				info.State.Lost = &jetstream.LostStreamData{Msgs: []uint64{1}}
				return &fakeJS{stream: &fakeStream{cached: info}}
			},
		},
		{
			name: "nil_after_info",
			pub:  pubRev1,
			js: func() *fakeJS {
				return &fakeJS{stream: &fakeStream{
					cached:   streamInfo(created, 0, 0),
					nilAfter: true,
				}}
			},
		},
		{
			name: "after_info_lost_messages",
			pub:  pubRev1,
			js: func() *fakeJS {
				after := streamInfo(created, 1, 1)
				after.State.Lost = &jetstream.LostStreamData{Msgs: []uint64{1}}
				return &fakeJS{stream: &fakeStream{
					cached: streamInfo(created, 1, 1),
					after:  after,
					msgs:   map[uint64]*jetstream.RawStreamMsg{1: rawMsg(1, msgRev1)},
				}}
			},
		},
		{
			name: "missing_sequence",
			pub:  pubRev1,
			js: func() *fakeJS {
				return &fakeJS{stream: &fakeStream{
					cached: streamInfo(created, 1, 1),
					getErr: map[uint64]error{1: jetstream.ErrMsgNotFound},
				}}
			},
		},
		{
			name: "wrong_sequence_number",
			pub:  pubRev1,
			js: func() *fakeJS {
				return &fakeJS{stream: &fakeStream{
					cached: streamInfo(created, 1, 1),
					msgs:   map[uint64]*jetstream.RawStreamMsg{1: rawMsg(9, msgRev1)},
				}}
			},
		},
		{
			name: "invalid_event_with_matching_nats_msg_id",
			pub:  pubRev1,
			js: func() *fakeJS {
				return &fakeJS{stream: &fakeStream{
					cached: streamInfo(created, 1, 1),
					msgs: map[uint64]*jetstream.RawStreamMsg{1: {
						Subject:  msgRev1.Subject,
						Sequence: 1,
						Header:   nats.Header{"Nats-Msg-Id": []string{pubRev1.EventID}},
						Data:     slices.Clone(msgRev1.Data),
					}},
				}}
			},
		},
		{
			name: "subject_mismatch",
			pub:  pubRev1,
			js: func() *fakeJS {
				m := rawMsg(1, msgRev1)
				m.Subject = "orders.other.v1"
				return &fakeJS{stream: &fakeStream{
					cached: streamInfo(created, 1, 1),
					msgs:   map[uint64]*jetstream.RawStreamMsg{1: m},
				}}
			},
		},
		{
			name: "data_mismatch",
			pub:  pubRev1,
			js: func() *fakeJS {
				m := rawMsg(1, msgRev1)
				m.Data = []byte("different-bytes")
				return &fakeJS{stream: &fakeStream{
					cached: streamInfo(created, 1, 1),
					msgs:   map[uint64]*jetstream.RawStreamMsg{1: m},
				}}
			},
		},
		{
			name: "ce_header_mismatch_with_identical_data",
			pub:  pubRev1,
			js: func() *fakeJS {
				m := rawMsg(1, msgRev1)
				m.Header["ce-entityrevision"] = []string{"2"}
				return &fakeJS{stream: &fakeStream{
					cached: streamInfo(created, 1, 1),
					msgs:   map[uint64]*jetstream.RawStreamMsg{1: m},
				}}
			},
		},
		{
			name: "extra_ce_header_lowercase",
			pub:  pubRev0,
			js: func() *fakeJS {
				m := rawMsg(1, msgRev0)
				m.Header["ce-entityrevision"] = []string{"1"}
				return &fakeJS{stream: &fakeStream{
					cached: streamInfo(created, 1, 1),
					msgs:   map[uint64]*jetstream.RawStreamMsg{1: m},
				}}
			},
		},
		{
			name: "extra_ce_header_mixed_case",
			pub:  pubRev0,
			js: func() *fakeJS {
				m := rawMsg(1, msgRev0)
				m.Header["Ce-Entityrevision"] = []string{"1"}
				return &fakeJS{stream: &fakeStream{
					cached: streamInfo(created, 1, 1),
					msgs:   map[uint64]*jetstream.RawStreamMsg{1: m},
				}}
			},
		},
		{
			name: "after_info_error",
			pub:  pubRev1,
			js: func() *fakeJS {
				return &fakeJS{stream: &fakeStream{
					cached:  streamInfo(created, 1, 1),
					infoErr: errors.New("stream info failed"),
					msgs:    map[uint64]*jetstream.RawStreamMsg{1: rawMsg(1, msgRev1)},
				}}
			},
		},
		{
			name: "stream_recreated_during_scan",
			pub:  pubRev1,
			js: func() *fakeJS {
				return &fakeJS{stream: &fakeStream{
					cached: streamInfo(created, 1, 1),
					after:  streamInfo(created.Add(time.Second), 1, 1),
					msgs:   map[uint64]*jetstream.RawStreamMsg{1: rawMsg(1, msgRev1)},
				}}
			},
		},
		{
			name: "stream_first_seq_changed",
			pub:  pubRev1,
			js: func() *fakeJS {
				return &fakeJS{stream: &fakeStream{
					cached: streamInfo(created, 1, 1),
					after:  streamInfo(created, 2, 1),
					msgs:   map[uint64]*jetstream.RawStreamMsg{1: rawMsg(1, msgRev1)},
				}}
			},
		},
		{
			name: "stream_last_seq_changed",
			pub:  pubRev1,
			js: func() *fakeJS {
				return &fakeJS{stream: &fakeStream{
					cached: streamInfo(created, 1, 1),
					after:  streamInfo(created, 1, 2),
					msgs:   map[uint64]*jetstream.RawStreamMsg{1: rawMsg(1, msgRev1)},
				}}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := repair.Inspect(t.Context(), tc.js(), tc.pub); !errors.Is(err, repair.ErrHistory) {
				t.Fatalf("%s = %v, want ErrHistory", tc.name, err)
			}
		})
	}
}

func TestLockAndCaseGuards(t *testing.T) {
	if _, err := repair.LoadPublication(t.Context(), nil, 7, "discarded", 1); !errors.Is(err, repair.ErrIneligible) {
		t.Fatalf("LoadPublication(nil pool) = %v, want ErrIneligible", err)
	}
	if _, err := repair.Lock(t.Context(), nil, 7); !errors.Is(err, repair.ErrIneligible) {
		t.Fatalf("Lock(nil tx) = %v, want ErrIneligible", err)
	}

	dbErr := errors.New("connection lost")
	for _, tc := range []struct {
		name string
		row  stubRow
		want error
	}{
		{"no_rows", stubRow{err: pgx.ErrNoRows}, repair.ErrIneligible},
		{"db_error", stubRow{err: dbErr}, dbErr},
		{"malformed_json", stubRow{state: "discarded", attempt: 1, args: []byte("{bad")}, repair.ErrIneligible},
		{"invalid_publication", stubRow{state: "discarded", attempt: 1, args: []byte("{}")}, outbox.ErrInvalid},
	} {
		t.Run("lock_"+tc.name, func(t *testing.T) {
			if _, err := repair.Lock(t.Context(), stubTx{row: tc.row}, 7); !errors.Is(err, tc.want) {
				t.Fatalf("Lock(%s) = %v, want %v", tc.name, err, tc.want)
			}
		})
	}

	created := time.Date(2026, 4, 1, 10, 0, 0, 0, time.UTC)
	pub, msg := newPublication(t, 1, []byte("order-1"))
	otherPub, _ := newPublication(t, 1, []byte("order-2"))

	absentEv, err := repair.Inspect(t.Context(), &fakeJS{stream: &fakeStream{
		cached: streamInfo(created, 0, 0),
	}}, pub)
	if err != nil {
		t.Fatal(err)
	}
	acceptedEv, err := repair.Inspect(t.Context(), &fakeJS{stream: &fakeStream{
		cached: streamInfo(created, 1, 1),
		msgs:   map[uint64]*jetstream.RawStreamMsg{1: rawMsg(1, msg)},
	}}, pub)
	if err != nil {
		t.Fatal(err)
	}
	otherEv, err := repair.Inspect(t.Context(), &fakeJS{stream: &fakeStream{
		cached: streamInfo(created, 0, 0),
	}}, otherPub)
	if err != nil {
		t.Fatal(err)
	}

	baseCase := lockCase(t, "discarded", 2, false, pub)
	for _, tc := range []struct {
		name  string
		setup func() (repair.Case, repair.Evidence)
	}{
		{
			name:  "zero_case",
			setup: func() (repair.Case, repair.Evidence) { return repair.Case{}, absentEv },
		},
		{
			name:  "zero_evidence",
			setup: func() (repair.Case, repair.Evidence) { return baseCase, repair.Evidence{} },
		},
		{
			name: "tampered_evidence_created",
			setup: func() (repair.Case, repair.Evidence) {
				ev := absentEv
				ev.Created = ev.Created.Add(time.Second)
				return baseCase, ev
			},
		},
		{
			name: "tampered_evidence_first",
			setup: func() (repair.Case, repair.Evidence) {
				ev := absentEv
				ev.First = 1
				return baseCase, ev
			},
		},
		{
			name: "tampered_evidence_last",
			setup: func() (repair.Case, repair.Evidence) {
				ev := absentEv
				ev.Last = 1
				return baseCase, ev
			},
		},
		{
			name: "tampered_evidence_accepted_zeroed",
			setup: func() (repair.Case, repair.Evidence) {
				ev := acceptedEv
				ev.Accepted = 0
				return baseCase, ev
			},
		},
		{
			name:  "mismatched_publication_binding",
			setup: func() (repair.Case, repair.Evidence) { return baseCase, otherEv },
		},
		{
			name: "tampered_case_state",
			setup: func() (repair.Case, repair.Evidence) {
				c := baseCase
				c.State = "cancelled"
				return c, absentEv
			},
		},
		{
			name: "tampered_case_attempt",
			setup: func() (repair.Case, repair.Evidence) {
				c := baseCase
				c.Attempt++
				return c, absentEv
			},
		},
		{
			name: "tampered_case_confirmed",
			setup: func() (repair.Case, repair.Evidence) {
				c := lockCase(t, "discarded", 2, true, pub)
				c.Confirmed = false
				return c, absentEv
			},
		},
		{
			name: "tampered_case_publication",
			setup: func() (repair.Case, repair.Evidence) {
				c := baseCase
				c.Publication.ImmutableAttributes = maps.Clone(c.Publication.ImmutableAttributes)
				c.Publication.EventID = otherPub.EventID
				return c, absentEv
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, ev := tc.setup()
			if c.Matches(ev) {
				t.Fatalf("%s unexpectedly matched", tc.name)
			}
			if err := c.Retry(t.Context(), nil, ev); !errors.Is(err, repair.ErrIneligible) {
				t.Fatalf("%s Retry = %v, want ErrIneligible", tc.name, err)
			}
		})
	}

	t.Run("confirmed_case_refuses_retry", func(t *testing.T) {
		c := lockCase(t, "discarded", 2, true, pub)
		if !c.Matches(absentEv) {
			t.Fatal("confirmed case should still match verified evidence")
		}
		if err := c.Retry(t.Context(), nil, absentEv); !errors.Is(err, repair.ErrIneligible) {
			t.Fatalf("confirmed Retry = %v, want ErrIneligible", err)
		}
	})
}
