//go:build !unix

package media

import "errors"

func realStatfs(string) (uint64, uint64, error) {
	return 0, 0, errors.New("statfs unsupported on this platform")
}
