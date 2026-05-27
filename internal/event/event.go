package event

// Event is the wire format for messages flowing through the events topic.
// Producer marshals it to JSON; consumer unmarshals it and projects it into CSV.
type Event struct {
	ID        string `json:"id"`
	Timestamp string `json:"timestamp"`
	Payload   string `json:"payload"`
}
