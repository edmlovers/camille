package chaostest

import (
	"testing"

	"github.com/edmlovers/camille/sdk"
)

func Run(t *testing.T, backend Backend) {
	backend.run(t, "OutageLongerThanLeaseKeepsFinishedStep", outageLongerThanLeaseKeepsFinishedStep)
	backend.run(t, "NextStepWaitsForAcknowledgedCheckpoint", nextStepWaitsForAcknowledgedCheckpoint)
	backend.run(t, "TransientErrorsNeverFailExecution", transientErrorsNeverFailExecution)
	backend.run(t, "DroppedCommitResponsesRepeatNothing", droppedCommitResponsesRepeatNothing)
	backend.run(t, "SignalDuringParkingIsNotLost", signalDuringParkingIsNotLost)
	backend.run(t, "PermanentErrorFailsExecutionAndFreesSlot", permanentErrorFailsExecutionAndFreesSlot)
	backend.run(t, "UnrecordableFailureFreesSlot", unrecordableFailureFreesSlot)
	backend.run(t, "UnstorableErrorTextIsSanitized", unstorableErrorTextIsSanitized)
	backend.run(t, "StuckCommitsDelayNoOtherExecution", stuckCommitsDelayNoOtherExecution)
	backend.run(t, "CancellationSurvivesFaults", cancellationSurvivesFaults)
	backend.run(t, "FinishedStepIsKeptWhenCanceled", finishedStepIsKeptWhenCanceled)
	backend.run(t, "NothingStartsOnceCancelHasReturned", nothingStartsOnceCancelHasReturned())
	backend.run(t, "StepTimeoutIsAnOutcome", stepTimeoutIsAnOutcome)

	backend.run(t, "LiveWorkerKeepsLeaseAfterOutage", liveWorkerKeepsLeaseAfterOutage)
	backend.run(t, "LiveWorkerKeepsLeaseWhileStorageOnlyReads", liveWorkerKeepsLeaseWhileOnlyReadsSucceed(false))
	backend.run(t, "LiveWorkerKeepsLeaseWhileEmptyCallsSucceed", liveWorkerKeepsLeaseWhileOnlyReadsSucceed(true))
	backend.run(t, "DroppedClaimResponsesCostNoAttempt", droppedClaimResponsesCostNoAttempt)
	backend.run(t, "DroppedClaimDuringShutdownIsReleased", droppedClaimDuringShutdownIsReleased)
	backend.run(t, "LateTurnEndKeepsNewerClaim", lateTurnEndKeepsNewerClaim())
	backend.run(t, "SupersededTurnKeepsNewerClaimOfItsWorker", supersededTurnKeepsNewerClaimOfItsWorker)
	backend.run(t, "LateClaimResponseKeepsItsLease", lateClaimKeepsItsLease(false))
	backend.run(t, "LostClaimFoundLateKeepsItsLease", lateClaimKeepsItsLease(true))
	backend.run(t, "DeferredStepWaitsForTheWorkflowToEnd", deferredStepWaitsForTheWorkflowToEnd)
	backend.run(t, "CrashedWorkerIsRecoveredDespiteErrors", crashedWorkerIsRecoveredDespiteErrors)
	backend.run(t, "PartitionedWorkerRecordsNothing", partitionedWorkerRecordsNothing)
	backend.run(t, "SkewedClocksFenceSupersededWorker", skewedClocksFenceSupersededWorker)
	backend.run(t, "MixedVersionsCompleteOnNewWorker", mixedVersionsCompleteOnNewWorker)
	backend.run(t, "GenuineMismatchFailsWithDiff", genuineMismatchFailsWithDiff)

	backend.run(t, "ShutdownWritesPendingCheckpoint", shutdownWritesPendingCheckpoint)
	backend.run(t, "ShutdownPastGraceReleasesCanceledStep", shutdownPastGraceReleasesCanceledStep)
	backend.run(t, "ShutdownAbandonsStepIgnoringCancellation", shutdownAbandonsStepIgnoringCancellation)

	for _, seed := range []uint64{1, 2, 3, 5, 8, 13} {
		seededChaos(t, backend, seed)
	}

	RunAtMostOnce(t, backend)
}

func RunAtMostOnce(t *testing.T, backend Backend) {
	backend.run(t, "AtMostOnceWaitsForAcknowledgedStart", atMostOnceWaitsForAcknowledgedStart)
	backend.run(t, "AtMostOnceNeverRunsWithoutStart", atMostOnceNeverRunsWithoutStart)
	backend.run(t, "AtMostOnceSurvivesDroppedResponses", atMostOnceSurvivesDroppedResponses)
	backend.run(t, "AtMostOnceKeepsOutcomeThroughOutage", atMostOnceKeepsOutcomeThroughOutage)
	backend.run(t, "AtMostOnceIsUnknownAfterCrash", atMostOnceIsUnknownAfterCrash)
	backend.run(t, "AtMostOnceIsUnknownWhenPartitioned", atMostOnceIsUnknownWhenPartitioned)
	backend.run(t, "AtMostOnceMayRunLateButNeverTwice", atMostOnceMayRunLateButNeverTwice)
	backend.run(t, "AtMostOnceIsUnknownAfterShutdown", atMostOnceIsUnknownAfterShutdown)
	backend.run(t, "AtMostOnceDoesNotRunWhenShutdownInterruptsItsStart", atMostOnceDoesNotRunWhenShutdownInterruptsItsStart)
	backend.run(t, "AtMostOnceIsRepeatedOnlyWithConfirmation", atMostOnceIsRepeatedOnlyWithConfirmation)
	backend.run(t, "AtMostOnceIsResolvedWhileItsWorkerIsStalled", atMostOnceIsResolvedWhileItsWorkerIsStalled)
	backend.run(t, "AtMostOnceDoesNotStartOnceCancelHasReturned", nothingStartsOnceCancelHasReturned(sdk.WithAtMostOnce()))
	backend.run(t, "AtMostOnceRunsOnceWhenAnEarlierTurnEndsLate", lateTurnEndKeepsNewerClaim(sdk.WithAtMostOnce()))

	for _, seed := range []uint64{1, 2, 3, 5, 8, 13} {
		atMostOnceSeededChaos(t, backend, seed)
	}
}
