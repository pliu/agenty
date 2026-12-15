package session

// ReportState tracks both the session-wide pricing cursor and the current
// run's deduplication cursor. Worker identity must be checked under lock.
type ReportState struct {
	RunID, WorkerID, Mode          string
	LastReported, Reported, TurnID int64
	Pending, Finished              bool
	Status                         RunStatus
	Balance                        Balance
}

func (s *ReportState) Accept(runID, workerID string, turn int64, cost CostUpdate) bool {
	if s.RunID != runID || s.WorkerID != workerID || turn <= s.Reported {
		return false
	}
	s.Balance = s.Balance.Advance(s.LastReported, cost)
	s.Reported, s.LastReported = turn, turn
	if s.Mode == ModeOneShot {
		if s.TurnID == 0 {
			s.TurnID = turn
		}
		// A report can arrive before the admission response.
		if s.Pending && !s.Finished {
			s.Pending = false
			s.Status = RunRunning
		}
	}
	return true
}

func (o Observation) Incomplete(reported int64) bool {
	return o.MissingEvidence || reported < o.FinalTurnID
}
