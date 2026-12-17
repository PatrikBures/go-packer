package packertest

import (
	"context"
	"crypto/sha256"
	"slices"
	"testing"
	"time"

	"go.pabu.dev/packer"
)

type StoreFactory func(t *testing.T) *packer.Packager

func RunSuite(t *testing.T, factory StoreFactory) {
	tests := []struct {
		name string
		run  func(t *testing.T, p *packer.Packager)
	}{
		{
			name: "PutGet",
			run:  testPutGet,
		},
		{
			name: "SamePackID",
			run:  testSamePackID,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := factory(t)
			tt.run(t, p)
		})
	}
}

func testPutGet(t *testing.T, p *packer.Packager) {

	data := []byte("hello there asdf")
	hash := sha256.Sum256(data)

	pctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(time.Millisecond*100))
	err := p.Put(pctx, hash[:], data)
	cancel()
	if err != nil {
		t.Fatal(err)
	}

	buf := make([]byte, 128)

	dataReceived, err := p.Get(hash[:], buf)
	if err != nil {
		t.Fatal(err)
	}

	if !slices.Equal(data, dataReceived) {
		t.Fatalf("did not receive same data\nwant: %s\nreceived: %s", data, dataReceived)
	}
}

func testSamePackID(t *testing.T, p *packer.Packager) {
	if err := p.Put(context.Background(), []byte("testchunk1"), []byte("asdf")); err != nil {
		t.Fatal(err)
	}

	pi, err := p.PackInfoAll()
	if err != nil {
		t.Fatal(err)
	}

	l := len(pi)

	if err := p.Close(); err != nil {
		t.Fatal(err)
	}

	if err := p.Init(); err != nil {
		t.Fatal(err)
	}

	if err := p.Put(context.Background(), []byte("testchunk2"), []byte("asdfaaaaa")); err != nil {
		t.Fatal(err)
	}

	pi, err = p.PackInfoAll()
	if err != nil {
		t.Fatal(err)
	}

	if len(pi) != l {
		t.Errorf("expected pack amount to not change, start=%d, end=%d\npacks: %+v", l, len(pi), pi)
	}
}
