package models

type Type int

// Represents the type of a MapReduce task (Map or Reduce).
const (
	Map Type = iota
	Reduce
)

func (t Type) ToString() string {
	switch t {
	case Map:
		return "Map"
	case Reduce:
		return "Reduce"
	default:
		return "Unknown"
	}
}