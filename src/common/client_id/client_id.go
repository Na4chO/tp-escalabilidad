package clientid

import (
	"fmt"
	"strconv"
	"strings"
)

type ID struct {
	Server string `json:"server"`
	Seq    uint32 `json:"seq"`
}

func (id ID) String() string {
	return id.Server + "-" + strconv.FormatUint(uint64(id.Seq), 10)
}

func Parse(s string) (ID, error) {
	sep := strings.LastIndexByte(s, '-')
	if sep < 0 {
		return ID{}, fmt.Errorf("invalid client id %q", s)
	}
	seq, err := strconv.ParseUint(s[sep+1:], 10, 32)
	if err != nil {
		return ID{}, fmt.Errorf("invalid client id %q: %w", s, err)
	}
	return ID{Server: s[:sep], Seq: uint32(seq)}, nil
}
