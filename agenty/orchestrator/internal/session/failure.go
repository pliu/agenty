package session

// FailureCode is independent of the user-facing explanation.
type FailureCode string

const (
	ImagePull   FailureCode = "image_pull"
	Scheduling  FailureCode = "scheduling"
	Volume      FailureCode = "volume"
	Credentials FailureCode = "credentials"
	Timeout     FailureCode = "timeout"
	Rejected    FailureCode = "rejected"
	Interrupted FailureCode = "interrupted"
	Exited      FailureCode = "exited"
)
