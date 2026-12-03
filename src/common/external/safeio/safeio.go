package safeio

import (
	"fmt"
	"io"
)

func ReadAll(reader io.Reader, size uint32) ([]byte, error) {
	buf := make([]byte, size)
	if _, err := io.ReadFull(reader, buf); err != nil {
		return nil, fmt.Errorf("%w: %w", io.ErrUnexpectedEOF, err)
	}
	return buf, nil
}

func WriteAll(writer io.Writer, msg []byte) error {
	written := 0
	for written < len(msg) {
		nwritten, err := writer.Write(msg[written:])
		if err != nil {
			return err
		}
		written += nwritten
	}
	return nil
}
