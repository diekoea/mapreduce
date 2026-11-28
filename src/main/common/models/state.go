package models

type State int

// Represents the state of a MapReduce job.
const (
	Idle State = iota
	InProgress
	Completed
	Faulted
)

func (s State) IsPending() bool {
	return s == Idle || s == InProgress
}

func (s State) IsTerminal() bool {
	return !s.IsPending()
}

func (s State) ToString() string {
	switch s {
	case Idle:
		return "Idle"
	case InProgress:
		return "InProgress"
	case Completed:
		return "Completed"
	case Faulted:
		return "Faulted"
	default:
		return "Unknown"
	}
}
