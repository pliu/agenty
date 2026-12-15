package session

// RunSummary is a read-only projection. It cannot be used for lifecycle writes.
type RunSummary struct {
	ID         string    `json:"id"`
	Status     RunStatus `json:"status"`
	StartedAt  string    `json:"started_at"`
	FinishedAt string    `json:"finished_at,omitempty"`
	TurnID     int64     `json:"turn_id,omitempty"`
}

func (s Run) Summary() RunSummary {
	return RunSummary{
		ID:         s.ID,
		Status:     s.Status,
		StartedAt:  s.StartedAt,
		FinishedAt: s.FinishedAt,
		TurnID:     s.TurnID,
	}
}

// Access is the immutable launch grant used for visibility checks.
type Access struct {
	Binding
	Mode   string `json:"mode"`
	Policy string `json:"policy"`
}

// Summary is a read-only projection. It cannot be used for lifecycle writes.
type Summary struct {
	HistoryAvailable bool `json:"history_available"`
	Access
	EstimatedCostUSD *float64   `json:"estimated_cost_usd"`
	CostPartial      bool       `json:"cost_partial"`
	ID               string     `json:"id"`
	Provider         string     `json:"provider"`
	Model            string     `json:"model,omitempty"`
	State            string     `json:"state"`
	DesiredState     string     `json:"desired_state"`
	Reason           string     `json:"reason,omitempty"`
	CreatedAt        string     `json:"created_at"`
	Title            string     `json:"title,omitempty"`
	Run              RunSummary `json:"run,omitzero"`
}

func (s Session) Summary() Summary {
	return Summary{
		Access:           Access{Binding: s.Binding, Mode: s.Mode, Policy: s.Policy},
		HistoryAvailable: s.State == StateStopped && s.VolumeID != "",
		EstimatedCostUSD: s.EstimatedCostUSD,
		CostPartial:      s.CostPartial,
		ID:               s.ID,
		Provider:         s.Provider,
		Model:            s.Model,
		State:            s.State,
		DesiredState:     s.DesiredState,
		Reason:           s.Reason,
		CreatedAt:        s.CreatedAt,
		Title:            s.Title,
		Run:              s.Run.Summary(),
	}
}
