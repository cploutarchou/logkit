package logkit

// Level is the severity of a log message.
// Levels go from the least severe (Trace) to the most severe (Panic).
type Level int

// The list of logging levels in increasing severity.
const (
	// Trace is very detailed information, mostly for developers.
	Trace Level = iota
	// Debug is helpful information for debugging.
	Debug
	// Info is general information about what the app is doing.
	Info
	// Warn means something unexpected happened but the app can continue.
	Warn
	// Error means a problem happened and some work failed.
	Error
	// Fatal means a critical error after which the app will exit.
	Fatal
	// Panic is a very serious error that triggers a panic.
	Panic
)

// String returns the uppercase name of the level.
// If the level is not known, it returns "UNKNOWN".
func (l Level) String() string {
	switch l {
	case Trace:
		return "TRACE"
	case Debug:
		return "DEBUG"
	case Info:
		return "INFO"
	case Warn:
		return "WARN"
	case Error:
		return "ERROR"
	case Fatal:
		return "FATAL"
	case Panic:
		return "PANIC"
	default:
		return "UNKNOWN"
	}
}
