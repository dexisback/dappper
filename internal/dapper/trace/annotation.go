//annotations according to the paper are timestamped records attached to a span
//A span tells us which operation happened and when it started/ended. annotation tell us what happened during that operation

// also according to the paper, there are 2 diff kinds of annotations  -- text based and key value
package trace

import "time"

type Annotation struct {
	Timestamp time.Time
	Message   string
	Fields    map[string]string
}
