package nodeagent

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
)

func previousReleaseState(t *testing.T) (*Config, []byte) {
	t.Helper()
	cfg := &Config{NodeID: "ct200", CommandSigningSecret: "previous-release-fixture-secret", CommandStatePath: filepath.Join(t.TempDir(), "commands.json")}
	var body []byte
	for _, suffix := range []string{"", ".journal"} {
		b, err := os.ReadFile("testdata/command-state-a03cd34.json" + suffix)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(cfg.CommandStatePath+suffix, b, 0600); err != nil {
			t.Fatal(err)
		}
		if suffix == "" {
			body = b
		}
	}
	return cfg, body
}

func TestCommandStatePreviousReleaseFixtureMigrates(t *testing.T) {
	cfg, body := previousReleaseState(t)
	// Frozen fixture generated using a03cd34 commands.go via go test -overlay.
	// The former loader rejects a file from its own save path.
	var old commandStateEnvelope
	if err := json.Unmarshal(body, &old); err != nil {
		t.Fatal(err)
	}
	if old.Version != 1 || checksumForStatePayload(old.State) == old.Checksum {
		t.Fatal("fixture does not reproduce the old checksum failure")
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	p := newCommandProcessor(cfg, log)
	if !p.Ready() || len(p.results) != 4 || p.fences[fenceKey("ct200-split", "27b")] != 9007199254740993 || p.commandFingerprints["refresh-key"] != "refresh-fingerprint" {
		t.Fatalf("ledger lost or blocked: %+v", p)
	}
	if got, err := exactFenceToken(p.results["load"].Result["fencing_token"]); err != nil || got != 9007199254740993 {
		t.Fatalf("result fence rounded: %d %v", got, err)
	}
	migrated, err := os.ReadFile(cfg.CommandStatePath)
	if err != nil {
		t.Fatal(err)
	}
	envelope, err := decodeCommandState(migrated)
	if err != nil || envelope.Version != commandStateVersion || envelope.State.JournalSequence != 2 {
		t.Fatalf("migration did not anchor v2: %+v %v", envelope, err)
	}
	if _, err := os.Stat(cfg.CommandStatePath + ".corrupt"); !os.IsNotExist(err) {
		t.Fatalf("valid previous state quarantined: %v", err)
	}
	if q := newCommandProcessor(cfg, log); !q.Ready() || len(q.results) != 4 || q.journalSequence != 2 {
		t.Fatalf("restart lost migrated state: %+v", q)
	}
}

func TestCommandStateChecksumAndVersionRemainFailClosed(t *testing.T) {
	_, body := previousReleaseState(t)
	for _, bad := range [][]byte{
		bytes.Replace(body, []byte("9007199254740993"), []byte("9007199254740994"), 1),
		bytes.Replace(body, []byte("\"version\": 1"), []byte("\"version\": 999"), 1),
	} {
		if _, err := decodeCommandState(bad); err == nil {
			t.Fatal("tampered or unknown state accepted")
		}
	}
}

func TestOfflineRecoverQuarantinedPreviousReleaseLedger(t *testing.T) {
	cfg, _ := previousReleaseState(t)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	// Reproduce the old loader's quarantine, with its valid ledger and journal.
	p := &commandProcessor{cfg: cfg, log: log}
	p.quarantineState()
	if err := RecoverCommandState(cfg, log, "operator-20261022"); err != nil {
		t.Fatal(err)
	}
	q := newCommandProcessor(cfg, log)
	if !q.Ready() || len(q.results) != 4 || q.fences[fenceKey("ct200-split", "27b")] != 9007199254740993 || q.recoveryEpoch != "operator-20261022" {
		t.Fatalf("offline recovery lost ledger: %+v", q)
	}
	if err := RecoverCommandState(cfg, log, "operator-20261022"); err == nil {
		t.Fatal("reused epoch accepted")
	}
}

func TestPreviousReleaseJournalReplayAndRollback(t *testing.T) {
	for _, prepared := range []bool{true, false} {
		name := "tampered"
		if prepared {
			name = "prepared"
		}
		t.Run(name, func(t *testing.T) {
			cfg, _ := previousReleaseState(t)
			path := cfg.CommandStatePath + ".journal"
			journal, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if prepared {
				journal = journal[:bytes.IndexByte(journal, '\n')+1]
			} else {
				journal = bytes.Replace(journal, []byte("\"state_hash\":\""), []byte("\"state_hash\":\"bad"), 1)
			}
			if err := os.WriteFile(path, journal, 0600); err != nil {
				t.Fatal(err)
			}
			p := newCommandProcessor(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
			if prepared {
				if !p.Ready() || p.journalSequence != 2 {
					t.Fatalf("prepared previous save not replayed: %+v", p)
				}
			} else {
				if p.Ready() || p.stateBlockReason != blockReasonDurability || len(p.results) != 4 {
					t.Fatalf("journal rollback not fenced: %+v", p)
				}
				if _, err := os.Stat(cfg.CommandStatePath); err != nil {
					t.Fatal("journal error quarantined valid primary", err)
				}
			}
		})
	}
}
