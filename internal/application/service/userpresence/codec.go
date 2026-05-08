package userpresence

import "strconv"

// parseLastSeen attempts to parse the cached last-seen value as a
// Unix-millis int64. The cache value is a Redis string (the upstream
// writer stores the integer textually); strconv handles both int64
// and JSON-quoted-int formats out of the box for plain-int strings.
//
// Returns (0, false) on any parse failure — callers fall through to
// the next resolution step instead of erroring. A malformed cache
// entry is rare and shouldn't fail the whole presence query.
func parseLastSeen(raw []byte) (int64, bool) {
	n, err := strconv.ParseInt(string(raw), 10, 64)
	if err != nil {
		return 0, false
	}
	return n, true
}
