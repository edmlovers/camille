package engine

import (
	"encoding/json"
	"fmt"

	"github.com/edmlovers/camille/storage"
)

type decidedVersion struct {
	value int
	seq   int64
}

func (w *WorkflowContext) Version(changeID string, minSupported, maxSupported int) (version int) {
	w.perform(fmt.Sprintf("Version %q", changeID), func() { version = w.version(changeID, minSupported, maxSupported) })
	return version
}

func (w *WorkflowContext) version(changeID string, minSupported, maxSupported int) int {
	if changeID == "" || minSupported > maxSupported {
		panic(abortDeterminism{err: &DeterminismError{
			ExecutionID: w.exec.ID,
			Seq:         w.nextSeq(),
			ActualType:  storage.EventVersionMarker,
			ActualKey:   changeID,
			Detail:      fmt.Sprintf("invalid version range [%d, %d]", minSupported, maxSupported),
		}})
	}
	w.requireValidName(storage.NameChangeID, changeID)

	decided, known := w.versions[changeID]
	ev, found := w.recordedEvent()
	switch {
	case found && ev.Type == storage.EventVersionMarker && ev.StepKey == changeID:
		recorded := w.recordedVersion(ev)
		if known && recorded != decided.value {
			w.abortMismatch(ev, storage.EventVersionMarker, changeID, fmt.Sprintf("recorded version %d, but an earlier call in this code already returned %d", recorded, decided.value))
		}
		decided = decidedVersion{value: recorded, seq: ev.Seq}
		w.cursor++
	case known:
	case found:
		decided = decidedVersion{value: minSupported, seq: ev.Seq}
	default:
		decided = w.recordVersion(changeID, maxSupported)
	}

	if decided.value < minSupported || decided.value > maxSupported {
		w.abortMismatch(storage.JournalEvent{Seq: decided.seq, Type: storage.EventVersionMarker, StepKey: changeID}, storage.EventVersionMarker, changeID,
			fmt.Sprintf("version %d of this execution is outside supported range [%d, %d]", decided.value, minSupported, maxSupported))
	}
	if w.versions == nil {
		w.versions = make(map[string]decidedVersion)
	}
	w.versions[changeID] = decided
	return decided.value
}

func (w *WorkflowContext) recordedVersion(ev storage.JournalEvent) int {
	var recorded int
	if err := json.Unmarshal(ev.Payload, &recorded); err != nil {
		w.abortMismatch(ev, storage.EventVersionMarker, ev.StepKey, fmt.Sprintf("corrupt version payload: %v", err))
	}
	return recorded
}

func (w *WorkflowContext) recordVersion(changeID string, version int) decidedVersion {
	if w.replayOnly {
		panic(suspendReplayDone{})
	}
	w.requireJournalRoom(fmt.Sprintf("version %q", changeID), 1)
	chosen := w.newEvent(storage.EventVersionMarker, changeID)
	chosen.Payload, _ = json.Marshal(version)
	w.record(chosen)
	return decidedVersion{value: version, seq: chosen.Seq}
}
