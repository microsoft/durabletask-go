package payload

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"

	"github.com/microsoft/durabletask-go/api"
	"github.com/microsoft/durabletask-go/internal/largepayload"
	"github.com/stretchr/testify/require"
)

type failingReader struct {
	data []byte
	err  error
}

func (r *failingReader) Read(buffer []byte) (int, error) {
	if len(r.data) == 0 {
		return 0, r.err
	}
	n := copy(buffer, r.data)
	r.data = r.data[n:]
	return n, nil
}

func TestReadBlobBodyClassifiesCorruptionAndTransportErrors(t *testing.T) {
	compressed, err := gzipPayload([]byte("payload payload payload"))
	require.NoError(t, err)
	badChecksum := bytes.Clone(compressed)
	badChecksum[len(badChecksum)-8] ^= 0xff
	reset := errors.New("connection reset by peer")

	tests := []struct {
		name       string
		body       io.Reader
		compressed bool
		wantErr    error
		permanent  bool
	}{
		{name: "bad header", body: bytes.NewReader([]byte("not gzip at all")), compressed: true, wantErr: api.ErrLargePayloadIntegrity, permanent: true},
		{name: "bad checksum", body: bytes.NewReader(badChecksum), compressed: true, wantErr: api.ErrLargePayloadIntegrity, permanent: true},
		{name: "empty stored blob", body: bytes.NewReader(nil), compressed: true, wantErr: api.ErrLargePayloadIntegrity, permanent: true},
		{name: "empty plain blob", body: bytes.NewReader(nil)},
		{name: "truncated stored blob", body: bytes.NewReader(compressed[:len(compressed)/2]), compressed: true, wantErr: api.ErrLargePayloadIntegrity, permanent: true},
		{name: "reset reading header", body: &failingReader{data: compressed[:4], err: reset}, compressed: true, wantErr: reset},
		{name: "reset reading body", body: &failingReader{data: compressed[:len(compressed)/2], err: reset}, compressed: true, wantErr: reset},
		{name: "canceled reading plain body", body: &failingReader{data: []byte("pay"), err: context.Canceled}, wantErr: context.Canceled},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := readBlobBody(test.body, test.compressed, 1024)
			if test.wantErr == nil {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, test.wantErr)
			require.Equal(t, test.permanent, largepayload.IsPermanent(err))
		})
	}
}
